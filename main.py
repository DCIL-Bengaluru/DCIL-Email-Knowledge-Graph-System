"""
DCIL Mail KG (Local)  —  Backend API  (Vector-Augmented Rewrite)
=================================================================
Changes from previous version:
  - SQLite WAL mode + busy_timeout for concurrent reads during writes
  - Vector store (LanceDB) integrated via KGBuilder
  - Project delete clears Neo4j + LanceDB + SQLite (full cleanup)
  - Pending-push queue: if agent is unreachable at ingest time,
    we mark emails pending and a worker retries every 60s
  - Attachment blobs can optionally be stored on filesystem
    (set STORE_BLOBS_ON_FS=True below) — default False to stay
    compatible with existing DBs.
"""

import uvicorn, sqlite3, json, uuid, threading, shutil, tempfile, os, time, zipfile
from datetime import datetime
from pathlib import Path
from typing import List, Optional

import requests as http
from fastapi import FastAPI, HTTPException, Depends, UploadFile, File, BackgroundTasks, Form, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse, Response
from pydantic import BaseModel

from graph_builder import KGBuilder, OllamaProvider, GeminiProvider, OllamaEmbedder
from auth import (
    init_user_tables, create_user, authenticate_user,
    create_token, get_current_user, update_agent_url, get_user_by_id
)
from pst_processor import extract_emails_from_pst, check_pst_support
from folder_ingest import scan_email_folders, scan_root, ParsedEmail, ProjectDocument

# ══════════════════════════════════════════════════════════════
#  CONFIG
# ══════════════════════════════════════════════════════════════

NEO4J_URI  = "bolt://localhost:7687"
NEO4J_USER = "neo4j"
NEO4J_PASS = "Neo4jGeeqo2024"
DB_PATH    = Path("kg_local.db")
LANCE_PATH = Path("./lance_db")
BLOB_DIR   = Path("./attachment_blobs")   # used only if STORE_BLOBS_ON_FS

# ── Valid project document types ─────────────────────────────
VALID_DOC_TYPES = [
    "Specification",
    "Scope",
    "Protocol",
    "Estimation",
    "Work Order",
    "Feedback",
    "Report",
    "Risk Register",
    "MOM/Training",
    "Best Practices",
    "Other",
]

# ── Upload base path: where project folders are created when
#    users upload ZIP files through the Create Project API ──
UPLOAD_BASE_PATH = Path(os.getenv(
    "UPLOAD_BASE_PATH",
    "/home/dcil/Desktop/Nitesh/VLM/phase1_dcil_mailkg/New Approach/files (17)/Uploaded Files"
))

# ── Opt-in: move attachment blobs to filesystem ──
# Set True for new deployments at medium scale.
# Existing deployments: leave False to keep SQLite blobs.
STORE_BLOBS_ON_FS = False

OLLAMA_URL = "http://localhost:11434"

# ═══════════════════════════════════════════════════════════════
#  MODEL STRATEGY
#  ┌──────────────────────────────────────────────────────────┐
#  │ Text Generation  → deepseek-r1:14b                      │
#  │ Vision Analysis  → qwen2.5vl:7b                         │
#  │ Chat Q&A         → deepseek-r1:14b                      │
#  │ Chat Q&A         → qwen2.5:14b     (non-reasoning, fast) │
#  │ Text Generation  → deepseek-r1:14b (reasoning, thorough) │
#  │ Vision Analysis  → qwen2.5vl:7b   (VLM, images)         │
#  │ Embeddings       → nomic-embed-text  (137M, 768d)       │
#  │ Total VRAM: ~15GB on 24GB M6000                         │
#  └──────────────────────────────────────────────────────────┘
# ═══════════════════════════════════════════════════════════════
GENERATION_MODEL = "deepseek-r1:14b"
CHAT_MODEL       = "qwen3:8b"
VISION_MODEL     = "qwen2.5vl:7b"
EMBED_MODEL      = "nomic-embed-text"

LLM_PROVIDER_GENERATION = OllamaProvider(url=OLLAMA_URL, model=GENERATION_MODEL)
LLM_PROVIDER_CHAT       = OllamaProvider(url=OLLAMA_URL, model=CHAT_MODEL)
LLM_PROVIDER_VISION     = OllamaProvider(url=OLLAMA_URL, model=VISION_MODEL)

EMBEDDER = OllamaEmbedder(url=OLLAMA_URL, model=EMBED_MODEL)

LLM_PROVIDER = LLM_PROVIDER_CHAT

# ══════════════════════════════════════════════════════════════
#  APP SETUP
# ══════════════════════════════════════════════════════════════

app = FastAPI(title="DCIL KG Local", version="3.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"],
                   allow_methods=["*"], allow_headers=["*"])


# ── Database (WAL + busy_timeout) ─────────────────────────────
def db():
    c = sqlite3.connect(DB_PATH, timeout=30.0)
    c.row_factory = sqlite3.Row
    # WAL lets readers proceed while a writer is active.
    # Busy timeout prevents immediate "database is locked" errors.
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA synchronous=NORMAL")
    c.execute("PRAGMA busy_timeout=5000")
    return c


def init_db():
    """
    Schema setup in three phases:
      1. CREATE TABLE IF NOT EXISTS   — makes sure tables exist (skipped if present)
      2. ALTER TABLE ADD COLUMN       — runs migrations on pre-existing tables
      3. CREATE INDEX IF NOT EXISTS   — safe only after columns exist

    Doing all three in one executescript() fails when an old DB already has
    the tables but is missing the newer columns that the indexes reference —
    e.g. idx_att_sha needs content_sha256 to exist first.
    """
    with db() as c:
        # ── Phase 1: tables ────────────────────────────────────────────
        c.executescript("""
        CREATE TABLE IF NOT EXISTS projects (
            id          TEXT PRIMARY KEY,
            name        TEXT NOT NULL,
            owner_name  TEXT DEFAULT '',
            created_at  TEXT,
            gen_status  TEXT DEFAULT 'idle',
            gen_error   TEXT,
            user_id     TEXT REFERENCES users(id)
        );
        CREATE TABLE IF NOT EXISTS emails (
            id               TEXT PRIMARY KEY,
            project_id       TEXT,
            message_id       TEXT,
            conversation_id  TEXT,
            subject          TEXT,
            sender_name      TEXT,
            sender_email     TEXT,
            date_time        TEXT,
            body_text        TEXT,
            to_list          TEXT,
            cc_list          TEXT,
            attachments      TEXT,
            attachment_names TEXT,
            attachment_count INTEGER DEFAULT 0,
            folder           TEXT,
            extraction_status TEXT DEFAULT 'pending',
            added_at         TEXT
        );
        CREATE TABLE IF NOT EXISTS attachment_contents (
            id                TEXT PRIMARY KEY,
            email_id          TEXT NOT NULL,
            project_id        TEXT NOT NULL,
            filename          TEXT NOT NULL,
            file_size         INTEGER DEFAULT 0,
            data_b64          TEXT,
            blob_path         TEXT,
            content_sha256    TEXT,
            extracted_text    TEXT,
            extraction_status TEXT DEFAULT 'pending',
            added_at          TEXT,
            FOREIGN KEY (email_id) REFERENCES emails(id)
        );
        CREATE TABLE IF NOT EXISTS email_images (
            -- Images extracted from PDF email exports. Each row is one
            -- substantive image (signature glyphs filtered out) with the
            -- raw PNG bytes plus the surrounding text context that
            -- helped the vision model interpret it.
            id                TEXT PRIMARY KEY,    -- uuid
            email_id          TEXT NOT NULL,
            project_id        TEXT NOT NULL,
            sha256            TEXT NOT NULL,       -- of png_b64 payload
            page_num          INTEGER,
            image_index       INTEGER,
            width             INTEGER,
            height            INTEGER,
            caption           TEXT,                -- extracted at parse time
            context           TEXT,                -- broader surrounding text
            png_b64           TEXT NOT NULL,       -- raw bytes (base64)
            description       TEXT,                -- vision-model output
            extraction_status TEXT DEFAULT 'pending',
            added_at          TEXT,
            FOREIGN KEY (email_id) REFERENCES emails(id)
        );
        CREATE TABLE IF NOT EXISTS project_documents (
            -- Project-level reference documents (specifications, work
            -- orders, format guides). Distinct from email attachments:
            -- attachments are owned by a specific email message;
            -- project documents apply to the whole project regardless
            -- of any email thread.
            --
            -- Stored alongside emails in the same per-project namespace
            -- (project_id) so deletion/cleanup is symmetric. Bytes
            -- live in data_b64 so the existing serving route doesn't
            -- need to know about a separate blob store.
            id                TEXT PRIMARY KEY,    -- uuid (deterministic)
            project_id        TEXT NOT NULL,
            filename          TEXT NOT NULL,
            doc_type          TEXT DEFAULT '',     -- Specification, Scope, Protocol, etc.
            version           TEXT DEFAULT 'v1',   -- v1, v2, 1.0, etc.
            file_size         INTEGER DEFAULT 0,
            data_b64          TEXT,                -- raw bytes (base64)
            content_sha256    TEXT,
            extracted_text    TEXT,                -- populated by ingest worker
            extraction_status TEXT DEFAULT 'pending',
            added_at          TEXT
        );
        CREATE TABLE IF NOT EXISTS project_doc_images (
            -- Inline images extracted from project doc PDFs (specs,
            -- format guides, etc). Distinct from email_images:
            -- email_images attach to a specific email message;
            -- project_doc_images attach to a project document.
            --
            -- Mirrors the email_images schema so the same VLM analysis
            -- pipeline can process both without table-specific code.
            -- Description gets populated by the generate worker
            -- (Phase 2.6) after qwen2.5vl analysis.
            id                TEXT PRIMARY KEY,    -- uuid (deterministic)
            project_id        TEXT NOT NULL,
            project_doc_id    TEXT NOT NULL,       -- parent doc
            page_num          INTEGER NOT NULL,
            image_index       INTEGER NOT NULL,
            sha256            TEXT NOT NULL,
            width             INTEGER,
            height            INTEGER,
            caption           TEXT,
            context           TEXT,
            png_b64           TEXT,                -- raw image bytes (base64)
            description       TEXT,                -- VLM-generated
            extraction_status TEXT DEFAULT 'pending',
            added_at          TEXT,
            FOREIGN KEY (project_doc_id) REFERENCES project_documents(id)
        );
        CREATE TABLE IF NOT EXISTS pending_pushes (
            id            TEXT PRIMARY KEY,
            project_id    TEXT NOT NULL,
            email_id      TEXT NOT NULL,
            user_id       TEXT NOT NULL,
            agent_url     TEXT NOT NULL,
            backend_url   TEXT NOT NULL,
            user_token    TEXT NOT NULL,
            email_payload TEXT NOT NULL,
            attempts      INTEGER DEFAULT 0,
            last_attempt  TEXT,
            last_error    TEXT,
            created_at    TEXT
        );
        """)

        # ── Phase 2: column migrations (safe on old DBs) ───────────────
        migrations = [
            ("emails",              "message_id",        "TEXT"),
            ("emails",              "conversation_id",   "TEXT"),
            ("emails",              "date_time",         "TEXT"),
            ("emails",              "attachment_names",  "TEXT"),
            ("emails",              "attachment_count",  "INTEGER DEFAULT 0"),
            ("emails",              "folder",            "TEXT"),
            ("emails",              "extraction_status", "TEXT DEFAULT 'pending'"),
            ("projects",            "user_id",           "TEXT"),
            ("projects",            "gen_status",        "TEXT DEFAULT 'idle'"),
            ("projects",            "gen_error",         "TEXT"),
            ("projects",            "owner_name",        "TEXT DEFAULT ''"),
            ("attachment_contents", "blob_path",         "TEXT"),
            ("attachment_contents", "content_sha256",    "TEXT"),
            ("project_documents",  "doc_type",          "TEXT DEFAULT ''"),
            ("project_documents",  "version",           "TEXT DEFAULT 'v1'"),
        ]
        for table, col, defn in migrations:
            try:
                c.execute(f"ALTER TABLE {table} ADD COLUMN {col} {defn}")
                print(f"  [DB] Migrated: {table}.{col}")
            except sqlite3.OperationalError as e:
                if "duplicate column" not in str(e).lower():
                    # Real error — log, don't swallow
                    print(f"  [DB] Migration note for {table}.{col}: {e}")

        # ── Phase 3: indexes (all columns guaranteed present now) ──────
        indexes = [
            "CREATE INDEX IF NOT EXISTS idx_emails_project   ON emails(project_id)",
            "CREATE INDEX IF NOT EXISTS idx_emails_status    ON emails(project_id, extraction_status)",
            "CREATE INDEX IF NOT EXISTS idx_emails_msgid     ON emails(message_id)",
            "CREATE INDEX IF NOT EXISTS idx_emails_date      ON emails(date_time)",
            "CREATE INDEX IF NOT EXISTS idx_emails_dedup     ON emails(project_id, sender_email, date_time, subject)",
            "CREATE INDEX IF NOT EXISTS idx_att_project      ON attachment_contents(project_id)",
            "CREATE INDEX IF NOT EXISTS idx_att_email        ON attachment_contents(email_id)",
            "CREATE INDEX IF NOT EXISTS idx_att_sha          ON attachment_contents(content_sha256)",
            "CREATE INDEX IF NOT EXISTS idx_pending_project  ON pending_pushes(project_id)",
            "CREATE INDEX IF NOT EXISTS idx_img_project      ON email_images(project_id)",
            "CREATE INDEX IF NOT EXISTS idx_img_email        ON email_images(email_id)",
            "CREATE INDEX IF NOT EXISTS idx_img_sha          ON email_images(sha256)",
            "CREATE INDEX IF NOT EXISTS idx_img_status       ON email_images(project_id, extraction_status)",
            "CREATE INDEX IF NOT EXISTS idx_pdoc_project     ON project_documents(project_id)",
            "CREATE INDEX IF NOT EXISTS idx_pdoc_sha         ON project_documents(content_sha256)",
            "CREATE INDEX IF NOT EXISTS idx_pdoc_status      ON project_documents(project_id, extraction_status)",
            "CREATE INDEX IF NOT EXISTS idx_pdimg_project    ON project_doc_images(project_id)",
            "CREATE INDEX IF NOT EXISTS idx_pdimg_doc        ON project_doc_images(project_id, project_doc_id)",
            "CREATE INDEX IF NOT EXISTS idx_pdimg_sha        ON project_doc_images(sha256)",
            "CREATE INDEX IF NOT EXISTS idx_pdimg_status     ON project_doc_images(project_id, extraction_status)",
        ]
        for stmt in indexes:
            try:
                c.execute(stmt)
            except sqlite3.OperationalError as e:
                print(f"  [DB] Index skipped: {e}")

    init_user_tables()

    if STORE_BLOBS_ON_FS:
        BLOB_DIR.mkdir(parents=True, exist_ok=True)


init_db()


# ── Attachment blob helpers ────────────────────────────────────
def _blob_path_for(project_id: str, att_id: str) -> Path:
    p = BLOB_DIR / project_id
    p.mkdir(parents=True, exist_ok=True)
    return p / f"{att_id}.bin"


def store_attachment_blob(project_id: str, att_id: str, data_b64: str) -> tuple[str, str]:
    """
    Returns (data_b64_for_db, blob_path_for_db).
    If STORE_BLOBS_ON_FS is True, writes raw bytes to disk and returns
    (empty, path). Otherwise returns (b64, empty).
    """
    import base64
    if not STORE_BLOBS_ON_FS:
        return (data_b64, "")
    try:
        raw = base64.b64decode(data_b64)
        path = _blob_path_for(project_id, att_id)
        path.write_bytes(raw)
        return ("", str(path))
    except Exception as e:
        print(f"  [Blob] FS write failed, falling back to SQLite: {e}")
        return (data_b64, "")


def read_attachment_bytes(row: dict) -> Optional[bytes]:
    import base64
    bp = row.get("blob_path") or ""
    if bp:
        try:
            return Path(bp).read_bytes()
        except Exception as e:
            print(f"  [Blob] FS read error: {e}")
            return None
    b64 = row.get("data_b64") or ""
    if b64:
        try:
            return base64.b64decode(b64)
        except Exception:
            return None
    return None


# ── Generation lock (one job per project at a time) ───────────
_gen_locks: dict[str, threading.Lock] = {}
_gen_locks_mutex = threading.Lock()

def get_project_lock(pid: str) -> threading.Lock:
    with _gen_locks_mutex:
        if pid not in _gen_locks:
            _gen_locks[pid] = threading.Lock()
        return _gen_locks[pid]


# ── Models ────────────────────────────────────────────────────
class RegisterIn(BaseModel):
    username: str
    email:    str
    password: str

class LoginIn(BaseModel):
    username: str
    password: str


class ProjectIn(BaseModel):
    name: str
    owner_name: Optional[str] = ""

class Recipient(BaseModel):
    name:  Optional[str] = None
    email: Optional[str] = None

class Attachment(BaseModel):
    name:        str
    size:        Optional[int]  = None
    contentType: Optional[str]  = None
    isInline:    Optional[bool] = False

class EmailIn(BaseModel):
    messageId:           Optional[str]       = None
    conversationId:      Optional[str]       = None
    subject:             str
    senderName:          str
    senderEmail:         str
    dateTime:            Optional[str]       = None
    bodyText:            Optional[str]       = ""
    to:                  List[Recipient]     = []
    cc:                  List[Recipient]     = []
    attachments:         List[Attachment]    = []
    attachmentCount:     Optional[int]       = 0
    attachmentNames:     Optional[List[str]] = []
    folder:              Optional[str]       = None
    fetched_attachments: Optional[List[dict]]= []

class BatchIn(BaseModel):
    project_id:     str
    emails:         List[EmailIn]
    attachment_map: Optional[dict] = {}

class AttachmentStoreIn(BaseModel):
    project_id:    str
    email_subject: Optional[str] = ""
    email_sender:  Optional[str] = ""
    email_id:      Optional[str] = None
    message_id:    Optional[str] = None
    attachments:   List[dict]

class ChatIn(BaseModel):
    question: str
    history:  Optional[List[dict]] = []


# ── KG instance ───────────────────────────────────────────────
kg = KGBuilder(
    neo4j_uri           = NEO4J_URI,
    neo4j_user          = NEO4J_USER,
    neo4j_password      = NEO4J_PASS,
    provider            = LLM_PROVIDER_CHAT,
    generation_provider = LLM_PROVIDER_GENERATION,
    vision_provider     = LLM_PROVIDER_VISION,
    embedder            = EMBEDDER,
    db_path             = DB_PATH,
    lance_path          = str(LANCE_PATH),
)
# PPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPP
#  DASHBOARD HELPERS
# PPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPP

def _get_stats(pid: str) -> dict:
    """Stat chips: emails, attachments, project docs, images, and
    Neo4j-derived people/decisions/queries/actions counts."""
    stats = {
        "emails": 0, "attachments": 0, "project_documents": 0,
        "images": 0, "people": 0, "decisions": 0,
        "queries": 0, "actions": 0,
    }

    with db() as c:
        stats["emails"] = c.execute(
            "SELECT COUNT(*) FROM emails WHERE project_id=?", (pid,)
        ).fetchone()[0]

        stats["attachments"] = c.execute(
            "SELECT COUNT(*) FROM attachment_contents WHERE project_id=?", (pid,)
        ).fetchone()[0]

        stats["project_documents"] = c.execute(
            "SELECT COUNT(*) FROM project_documents WHERE project_id=?", (pid,)
        ).fetchone()[0]

        img_email = c.execute(
            "SELECT COUNT(*) FROM email_images WHERE project_id=?", (pid,)
        ).fetchone()[0]
        img_pdoc = c.execute(
            "SELECT COUNT(*) FROM project_doc_images WHERE project_id=?", (pid,)
        ).fetchone()[0]
        stats["images"] = img_email + img_pdoc

    try:
        with kg.driver.session() as s:
            row = s.run("""
                MATCH (:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                OPTIONAL MATCH (p:Person {project_id:$pid})
                OPTIONAL MATCH (d:Decision {project_id:$pid})
                OPTIONAL MATCH (q:Query {project_id:$pid})
                OPTIONAL MATCH (a:ActionItem {project_id:$pid})
                RETURN count(DISTINCT p) AS people,
                       count(DISTINCT d) AS decisions,
                       count(DISTINCT q) AS queries,
                       count(DISTINCT a) AS actions
            """, pid=pid).single()
            if row:
                stats["people"]    = int(row["people"] or 0)
                stats["decisions"] = int(row["decisions"] or 0)
                stats["queries"]   = int(row["queries"] or 0)
                stats["actions"]   = int(row["actions"] or 0)
    except Exception as e:
        print(f"  [Dashboard] Neo4j stats error (non-fatal): {e}")

    return stats


def _get_status(pid: str) -> dict:
    """Generation status + progress, same parsing as /status route."""
    import re as _re
    with db() as c:
        row = c.execute(
            "SELECT gen_status, gen_error FROM projects WHERE id=?", (pid,)
        ).fetchone()
    if not row:
        return {"status": "unknown", "phase": "unknown", "progress": None, "error": None}

    raw = row["gen_status"] or "idle"
    phase = raw
    progress = None
    m = _re.match(r"^(\S+)\s+(\d+)\s*/\s*(\d+)$", raw)
    if m:
        phase    = m.group(1)
        progress = {"current": int(m.group(2)), "total": int(m.group(3))}

    return {"status": raw, "phase": phase, "progress": progress, "error": row["gen_error"]}


def _get_open_items(pid: str, limit: int = 15) -> dict:
    """Action items + open queries, unconditional (not keyword-gated like chat)."""
    out = {"actions": [], "queries": []}
    try:
        with kg.driver.session() as s:
            out["actions"] = [dict(r) for r in s.run("""
                MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                MATCH (e)-[:HAS_ACTION_ITEM]->(a:ActionItem)
                RETURN a.task        AS task,
                       a.assigned_to AS assigned_to,
                       a.deadline    AS deadline,
                       e.subject     AS email_subject,
                       e.date_time   AS date
                ORDER BY e.date_time DESC LIMIT $limit
            """, pid=pid, limit=limit)]

            out["queries"] = [dict(r) for r in s.run("""
                MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                MATCH (e)-[:RAISES_QUERY]->(q:Query)
                WHERE q.status IS NULL OR q.status <> 'resolved'
                RETURN q.question  AS question,
                       q.raised_by AS raised_by,
                       q.status    AS status,
                       e.subject   AS email_subject,
                       e.date_time AS date
                ORDER BY e.date_time DESC LIMIT $limit
            """, pid=pid, limit=limit)]
    except Exception as e:
        print(f"  [Dashboard] open_items error: {e}")
    return out


def _get_top_people(pid: str, limit: int = 10) -> list:
    """Ranked list of most-mentioned people across the project."""
    try:
        with kg.driver.session() as s:
            rows = s.run("""
                MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                MATCH (p:Person)-[:MENTIONED_IN|SENT_BY]-(e)
                WITH p, count(e) AS mentions
                RETURN DISTINCT p.name AS name, p.email AS email,
                                p.role AS role, mentions
                ORDER BY mentions DESC LIMIT $limit
            """, pid=pid, limit=limit)
            return [dict(r) for r in rows]
    except Exception as e:
        print(f"  [Dashboard] top_people error: {e}")
        return []


def _get_doc_breakdown(pid: str) -> dict:
    """Project document counts by type, plus which valid types are missing."""
    with db() as c:
        rows = c.execute("""
            SELECT COALESCE(NULLIF(doc_type, ''), 'Unspecified') AS doc_type,
                   COUNT(*) AS n
            FROM project_documents
            WHERE project_id=?
            GROUP BY doc_type
            ORDER BY n DESC
        """, (pid,)).fetchall()

    breakdown = [{"doc_type": r["doc_type"], "count": r["n"]} for r in rows]
    present_types = {r["doc_type"] for r in breakdown}
    missing_types = [t for t in VALID_DOC_TYPES if t not in present_types]

    return {"breakdown": breakdown, "missing_types": missing_types}


def _get_key_doc_type_counts(pid: str) -> dict:
    """
    Explicit counts for the doc_type categories called out on the
    dashboard: Feedback, Specification, and Query. Pulled straight
    from project_documents.doc_type (no extra round-trip needed 
    reuses the same table _get_doc_breakdown queries).

    Note: 'Query' is not one of the VALID_DOC_TYPES a user can pick
    when uploading a project document (Specification/Scope/Protocol/
    etc. are  see VALID_DOC_TYPES), so this will read 0 unless a
    document was actually tagged doc_type='Query'. If what's wanted
    instead is the count of open questions raised in email threads
    (Neo4j Query nodes, not uploaded documents), that number already
    lives in stats['queries'] / open_items['queries'] see the
    'queries_raised' field below, included for both interpretations.
    """
    with db() as c:
        def _count_for(doc_type: str) -> int:
            row = c.execute("""
                SELECT COUNT(*) FROM project_documents
                WHERE project_id=? AND doc_type=?
            """, (pid, doc_type)).fetchone()
            return row[0] if row else 0

        feedback_docs      = _count_for("Feedback")
        specification_docs = _count_for("Specification")
        query_docs          = _count_for("Query")  # 0 unless explicitly tagged

    # Separate concept: open questions raised in emails (Neo4j Query
    # nodes) not the same as a "Query" doc_type. Included for clarity.
    queries_raised = 0
    try:
        with kg.driver.session() as s:
            row = s.run("""
                MATCH (:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                OPTIONAL MATCH (q:Query {project_id:$pid})
                RETURN count(DISTINCT q) AS n
            """, pid=pid).single()
            queries_raised = int(row["n"] or 0) if row else 0
    except Exception as e:
        print(f"  [Dashboard] key_doc_type_counts queries_raised error: {e}")

    return {
        "feedback_documents":      feedback_docs,
        "specification_documents": specification_docs,
        "query_documents":         query_docs,       # doc_type='Query' uploads (likely 0)
        "queries_raised":          queries_raised,    # open questions from email content
    }


def _get_recent_activity(pid: str, limit: int = 15) -> list:
    """Merged, timestamp-sorted feed of recently ingested emails,
    attachments, and project documents."""
    items = []
    with db() as c:
        for r in c.execute("""
            SELECT subject AS title, sender_name AS actor, added_at
            FROM emails WHERE project_id=? ORDER BY added_at DESC LIMIT ?
        """, (pid, limit)).fetchall():
            items.append({
                "type": "email", "title": r["title"] or "(no subject)",
                "actor": r["actor"] or "", "added_at": r["added_at"],
            })

        for r in c.execute("""
            SELECT filename AS title, added_at
            FROM attachment_contents WHERE project_id=? ORDER BY added_at DESC LIMIT ?
        """, (pid, limit)).fetchall():
            items.append({
                "type": "attachment", "title": r["title"],
                "actor": "", "added_at": r["added_at"],
            })

        for r in c.execute("""
            SELECT filename AS title, doc_type, added_at
            FROM project_documents WHERE project_id=? ORDER BY added_at DESC LIMIT ?
        """, (pid, limit)).fetchall():
            items.append({
                "type": "project_doc", "title": r["title"],
                "actor": r["doc_type"] or "", "added_at": r["added_at"],
            })

    items.sort(key=lambda x: x["added_at"] or "", reverse=True)
    return items[:limit]


def _get_mails_per_date(pid: str) -> list:
    """Number of emails ingested per calendar date (date_time truncated
    to YYYY-MM-DD). Handles NULL/empty date_time by grouping under
    'unknown' so the query never silently drops rows."""
    with db() as c:
        rows = c.execute("""
            SELECT
                CASE
                    WHEN date_time IS NULL OR date_time = '' THEN 'unknown'
                    ELSE substr(date_time, 1, 10)
                END AS mail_date,
                COUNT(*) AS n
            FROM emails
            WHERE project_id = ?
            GROUP BY mail_date
            ORDER BY mail_date ASC
        """, (pid,)).fetchall()
    return [{"date": r["mail_date"], "count": r["n"]} for r in rows]


def _get_mails_with_documents(pid: str) -> dict:
    """Count of distinct emails that have at least one attachment,
    vs emails with none. Uses attachment_contents as the source of
    truth (not just attachment_count on the email row, which can be
    stale if attachments failed to store)."""
    with db() as c:
        total_emails = c.execute(
            "SELECT COUNT(*) FROM emails WHERE project_id=?", (pid,)
        ).fetchone()[0]

        with_docs = c.execute("""
            SELECT COUNT(DISTINCT email_id)
            FROM attachment_contents
            WHERE project_id=?
        """, (pid,)).fetchone()[0]

    return {
        "with_documents":    with_docs,
        "without_documents": max(total_emails - with_docs, 0),
        "total_emails":      total_emails,
    }


def _get_mails_with_images(pid: str) -> dict:
    """Count of distinct emails that have at least one inline image
    (from PDF email exports), vs emails with none."""
    with db() as c:
        total_emails = c.execute(
            "SELECT COUNT(*) FROM emails WHERE project_id=?", (pid,)
        ).fetchone()[0]

        with_images = c.execute("""
            SELECT COUNT(DISTINCT email_id)
            FROM email_images
            WHERE project_id=?
        """, (pid,)).fetchone()[0]

    return {
        "with_images":    with_images,
        "without_images": max(total_emails - with_images, 0),
        "total_emails":   total_emails,
    }


# PPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPP
#  ALL-PROJECTS DASHBOARD (no pid required)
# PPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPPP

@app.get("/dashboard/all")
def get_dashboard_all(user: dict = Depends(get_current_user)):
    """
    Returns dashboard data for every project owned by the current user,
    in a single payload  plus a rollup summed across all of them.
    """
    with db() as c:
        rows = c.execute(
            """SELECT id, name, owner_name, created_at, gen_status
               FROM projects
               WHERE user_id = ?
               ORDER BY created_at DESC""",
            (user["id"],)
        ).fetchall()

    projects_out = []

    rollup_stats = {
        "emails": 0, "attachments": 0, "project_documents": 0,
        "images": 0, "people": 0, "decisions": 0,
        "queries": 0, "actions": 0,
    }
    rollup_mails_per_date: dict[str, int] = {}
    rollup_with_docs = 0
    rollup_without_docs = 0
    rollup_with_images = 0
    rollup_without_images = 0
    rollup_total_emails = 0

    rollup_feedback_docs      = 0
    rollup_specification_docs = 0
    rollup_query_docs         = 0
    rollup_queries_raised     = 0

    for r in rows:
        pid = r["id"]

        topics = []
        contradictions = []
        if kg.enhancements:
            try:
                topics = kg.enhancements.get_topics(pid)
            except Exception as e:
                print(f"  [DashboardAll] topics error ({pid[:8]}): {e}")
            try:
                contradictions = kg.enhancements.get_contradictions(pid)
            except Exception as e:
                print(f"  [DashboardAll] contradictions error ({pid[:8]}): {e}")

        stats                = _get_stats(pid)
        gen_status           = _get_status(pid)
        open_items           = _get_open_items(pid)
        top_people           = _get_top_people(pid)
        doc_breakdown        = _get_doc_breakdown(pid)
        key_doc_type_counts  = _get_key_doc_type_counts(pid)
        recent_activity      = _get_recent_activity(pid)
        mails_per_date       = _get_mails_per_date(pid)
        mails_with_documents = _get_mails_with_documents(pid)
        mails_with_images    = _get_mails_with_images(pid)

        projects_out.append({
            "id":                    pid,
            "name":                  r["name"],
            "owner_name":            r["owner_name"] or "",
            "created_at":            r["created_at"],
            "stats":                 stats,
            "gen_status":            gen_status,
            "open_items":            open_items,
            "top_people":            top_people,
            "topics":                topics,
            "contradictions":        contradictions,
            "doc_breakdown":         doc_breakdown,
            "key_doc_type_counts":   key_doc_type_counts,
            "recent_activity":       recent_activity,
            "mails_per_date":        mails_per_date,
            "mails_with_documents":  mails_with_documents,
            "mails_with_images":     mails_with_images,
        })

        for k in rollup_stats:
            rollup_stats[k] += stats.get(k, 0)

        for entry in mails_per_date:
            rollup_mails_per_date[entry["date"]] = (
                rollup_mails_per_date.get(entry["date"], 0) + entry["count"]
            )

        rollup_with_docs      += mails_with_documents["with_documents"]
        rollup_without_docs   += mails_with_documents["without_documents"]
        rollup_with_images    += mails_with_images["with_images"]
        rollup_without_images += mails_with_images["without_images"]
        rollup_total_emails   += mails_with_documents["total_emails"]

        rollup_feedback_docs      += key_doc_type_counts["feedback_documents"]
        rollup_specification_docs += key_doc_type_counts["specification_documents"]
        rollup_query_docs         += key_doc_type_counts["query_documents"]
        rollup_queries_raised     += key_doc_type_counts["queries_raised"]

    rollup_mails_per_date_list = [
        {"date": d, "count": n}
        for d, n in sorted(rollup_mails_per_date.items())
    ]

    return {
        "project_count": len(projects_out),
        "rollup": {
            "stats":                rollup_stats,
            "mails_per_date":       rollup_mails_per_date_list,
            "mails_with_documents": {
                "with_documents":    rollup_with_docs,
                "without_documents": rollup_without_docs,
                "total_emails":      rollup_total_emails,
            },
            "mails_with_images": {
                "with_images":    rollup_with_images,
                "without_images": rollup_without_images,
                "total_emails":   rollup_total_emails,
            },
            "key_doc_type_counts": {
                "feedback_documents":      rollup_feedback_docs,
                "specification_documents": rollup_specification_docs,
                "query_documents":         rollup_query_docs,
                "queries_raised":          rollup_queries_raised,
            },
        },
        "projects": projects_out,
    }

# ── Helpers ───────────────────────────────────────────────────
def require_project(pid: str, user_id: str):
    with db() as c:
        row = c.execute("SELECT id, user_id FROM projects WHERE id=?", (pid,)).fetchone()
    if not row:
        raise HTTPException(404, "Project not found")
    if row["user_id"] and row["user_id"] != user_id:
        raise HTTPException(403, "You don't have access to this project")

def set_status(pid, status):
    with db() as c:
        c.execute("UPDATE projects SET gen_status=? WHERE id=?", (status, pid))

def set_error(pid, err):
    with db() as c:
        c.execute("UPDATE projects SET gen_status='error', gen_error=? WHERE id=?", (err, pid))


# ══════════════════════════════════════════════════════════════
#  AUTH ROUTES
# ══════════════════════════════════════════════════════════════

@app.post("/auth/register", tags=["auth"])
def register(body: RegisterIn):
    user  = create_user(body.username, body.email, body.password)
    token = create_token(user["id"], user["username"])
    return {"token": token, "user": {"id": user["id"], "username": user["username"]}}


@app.post("/auth/login", tags=["auth"])
def login(body: LoginIn):
    user = authenticate_user(body.username, body.password)
    if not user:
        raise HTTPException(401, "Invalid username or password")
    token = create_token(user["id"], user["username"])
    return {
        "token": token,
        "user":  {
            "id":        user["id"],
            "username":  user["username"],
            "email":     user["email"],
            "agent_url": user.get("agent_url", "http://localhost:7000"),
        }
    }


@app.get("/auth/me", tags=["auth"])
def me(user: dict = Depends(get_current_user)):
    return {
        "id":        user["id"],
        "username":  user["username"],
        "email":     user["email"],
        "agent_url": user.get("agent_url", ""),   # kept for schema compat
    }


# NOTE: /auth/agent-url used to live here. Removed in v3.1 — there is
# no longer a Windows agent to point at. Emails are ingested from a
# filesystem root via POST /projects/{pid}/ingest-from-folder.


# ══════════════════════════════════════════════════════════════
#  SYSTEM ROUTES
# ══════════════════════════════════════════════════════════════

@app.get("/health")
def health():
    return {
        "status":    "ok",
        "provider":  LLM_PROVIDER.name,
        "model":     getattr(LLM_PROVIDER, "model", "?"),
        "llm":       f"{LLM_PROVIDER.name}/{getattr(LLM_PROVIDER, 'model', '?')}",
        "neo4j":     NEO4J_URI,
        "lance":     str(LANCE_PATH),
        "vector_stats": kg.vstore.stats(),
    }


# ══════════════════════════════════════════════════════════════
#  PROJECT ROUTES
# ══════════════════════════════════════════════════════════════

@app.get("/projects")
def list_projects(user: dict = Depends(get_current_user)):
    import re as _re
    with db() as c:
        rows = c.execute(
            """SELECT id, name, owner_name, created_at, gen_status
               FROM projects
               WHERE user_id = ?
               ORDER BY created_at DESC""",
            (user["id"],)
        ).fetchall()

        projects = []
        for r in rows:
            pid = r["id"]
            gen_status = r["gen_status"] or "idle"

            # Calculate progress: % of items with extraction_status='done'
            total = 0
            done = 0

            # Count emails
            e_total = c.execute(
                "SELECT COUNT(*) as n FROM emails WHERE project_id=?", (pid,)
            ).fetchone()["n"]
            e_done = c.execute(
                "SELECT COUNT(*) as n FROM emails WHERE project_id=? AND extraction_status='done'",
                (pid,)
            ).fetchone()["n"]
            total += e_total
            done += e_done

            # Count attachments
            a_total = c.execute(
                "SELECT COUNT(*) as n FROM attachment_contents WHERE project_id=?", (pid,)
            ).fetchone()["n"]
            a_done = c.execute(
                "SELECT COUNT(*) as n FROM attachment_contents WHERE project_id=? AND extraction_status='done'",
                (pid,)
            ).fetchone()["n"]
            total += a_total
            done += a_done

            # Count project documents
            d_total = c.execute(
                "SELECT COUNT(*) as n FROM project_documents WHERE project_id=?", (pid,)
            ).fetchone()["n"]
            d_done = c.execute(
                "SELECT COUNT(*) as n FROM project_documents WHERE project_id=? AND extraction_status='done'",
                (pid,)
            ).fetchone()["n"]
            total += d_total
            done += d_done

            # Count project doc images
            i_total = c.execute(
                "SELECT COUNT(*) as n FROM project_doc_images WHERE project_id=?", (pid,)
            ).fetchone()["n"]
            i_done = c.execute(
                "SELECT COUNT(*) as n FROM project_doc_images WHERE project_id=? AND extraction_status='done'",
                (pid,)
            ).fetchone()["n"]
            total += i_total
            done += i_done

            progress = round((done / total) * 100) if total > 0 else 0

            # ── Real-time Phase 1 progress from gen_status ──────
            # During Phase 1, emails aren't marked 'done' until all
            # finish. But gen_status shows "extracting 5/27" which
            # tells us how many have been processed so far. Use this
            # to show partial progress during the longest phase.
            if e_done == 0 and e_total > 0 and "extracting" in gen_status:
                m = _re.search(r"extracting\s+(\d+)/(\d+)", gen_status)
                if m:
                    phase1_done = int(m.group(1))
                    phase1_total = int(m.group(2))
                    # Phase 1 emails count as fractional progress
                    # Email extraction is typically ~60% of total work
                    if total > 0:
                        email_fraction = e_total / total
                        phase1_progress = (phase1_done / phase1_total) * email_fraction
                        progress = round(phase1_progress * 100)

            # If gen_status is 'done', force progress to 100
            if gen_status == "done":
                progress = 100

            projects.append({
                "id":         r["id"],
                "name":       r["name"],
                "owner_name": r["owner_name"] or "",
                "created_at": r["created_at"],
                "gen_status": gen_status,
                "progress":   progress,
            })

    return {"projects": projects}


@app.post("/projects")
def create_project(body: ProjectIn, user: dict = Depends(get_current_user)):
    pid = str(uuid.uuid4())
    now = datetime.utcnow().isoformat()
    owner = (body.owner_name or "").strip()
    with db() as c:
        c.execute(
            "INSERT INTO projects (id, name, owner_name, created_at, user_id) VALUES (?,?,?,?,?)",
            (pid, body.name.strip(), owner, now, user["id"])
        )
    kg.create_project_node(pid, body.name.strip())
    return {"id": pid, "name": body.name.strip(), "owner_name": owner, "created_at": now}


@app.post("/projects/create-with-upload")
async def create_project_with_upload(
    request: Request,
    bg: BackgroundTasks,
    project_name: str = Form("", description="Project name (required for new project, ignored if project_id is set)"),
    project_id:   str = Form("", description="Existing project ID. If set, adds files to this project instead of creating a new one."),
    owner_name:   str = Form("", description="Owner name (optional, for new project)"),
    project_type: str = Form("", description="Type for all files. Values: 'Project Documents' or 'Mails'"),
    doc_type:     str = Form("", description="Document type for Project Documents. Values: Specification, Scope, Protocol, etc."),
    version:      str = Form("v1", description="Version label for Project Documents. E.g. v1, v2"),
    file: Optional[UploadFile] = File(None, description="Upload a ZIP, PDF, DOCX, XLS, etc."),
    user: dict = Depends(get_current_user),
):
    """
    Unified project upload endpoint. Handles BOTH:
      - Creating a new project with files (send project_name)
      - Adding files to an existing project (send project_id)

    **New project:** project_name + files + types
    **Existing project:** project_id + files + types + doc_type + version

    For Project Documents: files stored as Project Documents/<doc_type>/<version>/
    For Mails: files stored as Mails/<date_folder>/

    Frontend (JavaScript):
        // New project:
        fd.append('project_name', 'Demo');
        fd.append('files', file1); fd.append('types', 'Project Documents');
        fd.append('doc_types', 'Specification'); fd.append('versions', 'v1');

        // Existing project:
        fd.append('project_id', '28681c7d-...');
        fd.append('files', file1); fd.append('types', 'Project Documents');
        fd.append('doc_types', 'Protocol'); fd.append('versions', 'v2');
    """
    import base64, hashlib

    # ── Collect files from raw form in original order ────────────
    # Read ALL files from form directly to preserve the frontend's
    # file ordering. The signature 'file' param grabs one file out
    # of order which breaks pairing with types[]/doc_types[]/versions[].
    real_files = []
    type_strings = []
    form = None

    try:
        form = await request.form()
        # Collect files from 'file' and 'files' fields in original order
        for key in ("file", "files"):
            for v in form.getlist(key):
                if hasattr(v, 'filename') and v.filename:
                    already = any(hasattr(r, 'filename') and r.filename == v.filename for r in real_files)
                    if not already:
                        real_files.append(v)

        # Fallback: if form had no files, use signature param (Swagger mode)
        if not real_files and file and hasattr(file, 'filename') and file.filename:
            real_files.append(file)

        for i, f in enumerate(real_files):
            print(f"  [CreateWithUpload] File[{i}]: {f.filename}")
        # Get per-file types from form — check multiple field names
        # Frontend may send: types, type, project_type (repeated), projectType
        raw_types = []
        for field_name in ("types", "type", "project_type", "projectType", "project_types"):
            vals = form.getlist(field_name)
            if vals:
                raw_types.extend(vals)
                break  # Use the first matching field name
        type_strings = [t for t in raw_types if isinstance(t, str) and t.strip()]

        # Get per-file doc_types from form
        raw_doc_types = []
        for field_name in ("doc_types", "doc_type", "documentType", "docType"):
            vals = form.getlist(field_name)
            if vals:
                raw_doc_types.extend(vals)
                break
        doc_type_strings = [t for t in raw_doc_types if isinstance(t, str)]

        # Get per-file versions from form
        raw_versions = []
        for field_name in ("versions", "version"):
            vals = form.getlist(field_name)
            if vals:
                raw_versions.extend(vals)
                break
        version_strings = [v for v in raw_versions if isinstance(v, str)]

        # Debug: log all form fields so we can see what the frontend sends
        all_form_keys = list(form.keys()) if form else []
        print(f"  [CreateWithUpload] Form fields: {all_form_keys}")
        if not type_strings:
            # Show what values each key has to help debug
            for k in all_form_keys:
                vals = form.getlist(k)
                str_vals = [v for v in vals if isinstance(v, str)]
                if str_vals:
                    print(f"    {k}: {str_vals}")
    except Exception as e:
        print(f"  [CreateWithUpload] Form read: {e}")
        doc_type_strings = []
        version_strings = []

    if not real_files:
        raise HTTPException(400, "No files uploaded")

    print(f"  [CreateWithUpload] Total files: {len(real_files)}, types: {type_strings}")

    # ── Determine mode: new project or existing project ─────────
    pid = project_id.strip() if isinstance(project_id, str) else ""
    pname = project_name.strip() if isinstance(project_name, str) else ""
    is_existing = bool(pid)
    now = datetime.utcnow().isoformat()

    if is_existing:
        # Adding to existing project
        require_project(pid, user["id"])
        with db() as c:
            proj = c.execute("SELECT name FROM projects WHERE id=?", (pid,)).fetchone()
        if not proj:
            raise HTTPException(404, "Project not found")
        pname = proj["name"]
        print(f"  [CreateWithUpload] Adding to existing project '{pname}' ({pid[:8]})")
    else:
        # Creating new project
        if not pname:
            raise HTTPException(400, "project_name is required for new projects")
        pid = str(uuid.uuid4())
        owner = owner_name.strip() if isinstance(owner_name, str) else ""
        with db() as c:
            c.execute(
                "INSERT INTO projects (id, name, owner_name, created_at, user_id) VALUES (?,?,?,?,?)",
                (pid, pname, owner, now, user["id"])
            )
        kg.create_project_node(pid, pname)
        print(f"  [CreateWithUpload] New project '{pname}' created — id: {pid[:8]}")

    # ── Assign types to files ───────────────────────────────────
    file_list = []

    if real_files and type_strings:
        # Paired mode: files[] + types[]
        if len(real_files) != len(type_strings):
            raise HTTPException(
                400,
                f"Mismatch: {len(real_files)} file(s) but {len(type_strings)} type(s). "
                f"Each file must have a matching type."
            )
        for f, t in zip(real_files, type_strings):
            file_list.append((f, t.strip()))

    elif real_files and project_type.strip():
        # All files use the single project_type
        for f in real_files:
            file_list.append((f, project_type.strip()))

    elif real_files:
        raise HTTPException(
            400,
            "Each file needs a type. Send a 'types' field for each file, "
            "or set 'project_type' to apply one type to all files."
        )
    else:
        raise HTTPException(400, "No files uploaded")

    # Validate types
    valid_types = {"project documents", "project docs", "mails"}
    for _, ft in file_list:
        if ft.lower() not in valid_types:
            raise HTTPException(
                400,
                f"Invalid type: '{ft}'. Must be 'Project Documents' or 'Mails'"
            )

    # ── Apply doc_type and version fallbacks ───────────────────
    # doc_type_strings and version_strings were already collected from form above.
    # Fallback to signature params for single-file / Swagger mode.
    if not doc_type_strings and doc_type.strip():
        doc_type_strings = [doc_type.strip()] * len(file_list)
    if not version_strings and version.strip():
        version_strings = [version.strip()] * len(file_list)

    # Pad to match file count
    while len(doc_type_strings) < len(file_list):
        doc_type_strings.append("")
    while len(version_strings) < len(file_list):
        version_strings.append("v1")

    # ── Create folders + extract files ──────────────────────────
    safe_name = "".join(
        ch if ch.isalnum() or ch in " _-.()" else "_"
        for ch in pname
    ).strip() or pid[:8]

    project_root = UPLOAD_BASE_PATH / safe_name
    total_extracted = 0
    file_results = []
    stored_file_metadata = []  # [(filename, doc_type, version), ...]

    for idx, (upload_file, raw_type) in enumerate(file_list):
        # Normalize type folder
        type_folder = "Mails" if "mail" in raw_type.lower() else "Project Documents"
        file_doc_type = doc_type_strings[idx] if idx < len(doc_type_strings) else ""
        file_version = version_strings[idx] if idx < len(version_strings) else "v1"

        # Build the storage directory
        if type_folder == "Project Documents" and file_doc_type:
            safe_doc_type = "".join(
                ch if ch.isalnum() or ch in " _-.()" else "_"
                for ch in file_doc_type
            ).strip() or "Other"
            safe_version = "".join(
                ch if ch.isalnum() or ch in " _-.v()" else "_"
                for ch in file_version
            ).strip() or "v1"
            type_dir = project_root / type_folder / safe_doc_type / safe_version
        else:
            type_dir = project_root / type_folder

        try:
            type_dir.mkdir(parents=True, exist_ok=True)
        except Exception as e:
            file_results.append({
                "filename": upload_file.filename,
                "type": type_folder,
                "status": "error",
                "message": f"Folder creation failed: {e}",
            })
            continue

        file_bytes = await upload_file.read()
        fname = upload_file.filename or "unnamed"

        if not file_bytes:
            file_results.append({
                "filename": fname, "type": type_folder,
                "status": "error", "message": "Empty file",
            })
            continue

        # Handle ZIP files — extract contents
        if fname.lower().endswith(".zip"):
            tmp_zip = type_dir / f"_upload_{pid[:8]}_{fname}"
            try:
                tmp_zip.write_bytes(file_bytes)
                if not zipfile.is_zipfile(tmp_zip):
                    tmp_zip.unlink(missing_ok=True)
                    file_results.append({
                        "filename": fname, "type": type_folder,
                        "status": "error", "message": "Not a valid ZIP",
                    })
                    continue

                with zipfile.ZipFile(tmp_zip, 'r') as zf:
                    for member in zf.namelist():
                        mp = Path(member)
                        if mp.is_absolute() or ".." in mp.parts:
                            tmp_zip.unlink(missing_ok=True)
                            raise HTTPException(400, f"ZIP has unsafe path: {member}")
                    zf.extractall(type_dir)
                    extracted = [n for n in zf.namelist() if not n.endswith("/")]
                    total_extracted += len(extracted)

                tmp_zip.unlink(missing_ok=True)

                # ── Flatten single-folder ZIP extraction ────────────
                subdirs = [d for d in type_dir.iterdir()
                           if d.is_dir() and not d.name.startswith("_upload_")]
                files_in_root = [f for f in type_dir.iterdir()
                                 if f.is_file() and not f.name.startswith("_upload_")]

                if len(subdirs) == 1 and len(files_in_root) == 0:
                    nested_dir = subdirs[0]
                    print(f"  [Upload] Flattening nested folder: {nested_dir.name}/")
                    for item in list(nested_dir.iterdir()):
                        dest = type_dir / item.name
                        if dest.exists():
                            continue
                        item.rename(dest)
                    try:
                        nested_dir.rmdir()
                    except OSError:
                        pass

                # ── Recursive extraction: extract nested ZIPs ───────
                # If the outer ZIP contained inner ZIP files (ZIP-of-ZIPs),
                # extract each into its own subfolder.
                nested_zips = [f for f in type_dir.iterdir()
                               if f.is_file() and f.suffix.lower() == ".zip"
                               and not f.name.startswith("_upload_")]
                if nested_zips:
                    nested_count = 0
                    for inner_zip in nested_zips:
                        try:
                            if not zipfile.is_zipfile(inner_zip):
                                continue
                            # Create subfolder from ZIP name (minus .zip)
                            inner_name = inner_zip.stem
                            inner_dir = type_dir / inner_name
                            inner_dir.mkdir(parents=True, exist_ok=True)
                            with zipfile.ZipFile(inner_zip, 'r') as izf:
                                for member in izf.namelist():
                                    mp = Path(member)
                                    if mp.is_absolute() or ".." in mp.parts:
                                        continue
                                izf.extractall(inner_dir)
                                inner_files = [n for n in izf.namelist() if not n.endswith("/")]
                                total_extracted += len(inner_files)
                                nested_count += len(inner_files)
                            # Remove the inner ZIP after extraction
                            inner_zip.unlink(missing_ok=True)
                        except Exception as ie:
                            print(f"  [Upload] Inner ZIP '{inner_zip.name}': {ie}")
                    if nested_count:
                        print(f"  [Upload] Extracted {len(nested_zips)} nested ZIPs → {nested_count} file(s)")

                file_results.append({
                    "filename": fname, "type": type_folder,
                    "doc_type": file_doc_type, "version": file_version,
                    "status": "extracted",
                    "files_count": len(extracted),
                })
                for ef in extracted:
                    stored_file_metadata.append((Path(ef).name, file_doc_type, file_version))
                print(f"  [Upload] ZIP '{fname}' → {len(extracted)} file(s) into {type_folder}" +
                      (f"/{file_doc_type}/{file_version}" if file_doc_type else ""))

            except HTTPException:
                raise
            except Exception as e:
                tmp_zip.unlink(missing_ok=True)
                file_results.append({
                    "filename": fname, "type": type_folder,
                    "status": "error", "message": str(e),
                })

        # Handle non-ZIP files — copy directly
        # For Mails: create a date subfolder so scan_root can find it
        else:
            if type_folder == "Mails":
                date_folder_name = datetime.utcnow().strftime("%d%b%Y")
                mail_date_dir = type_dir / date_folder_name
                mail_date_dir.mkdir(parents=True, exist_ok=True)
                dest = mail_date_dir / fname
            else:
                dest = type_dir / fname
            try:
                dest.write_bytes(file_bytes)
                total_extracted += 1
                file_results.append({
                    "filename": fname, "type": type_folder,
                    "doc_type": file_doc_type, "version": file_version,
                    "status": "stored",
                })
                stored_file_metadata.append((fname, file_doc_type, file_version))
                print(f"  [Upload] File '{fname}' → {type_folder}" +
                      (f"/{file_doc_type}/{file_version}" if file_doc_type else ""))
            except Exception as e:
                file_results.append({
                    "filename": fname, "type": type_folder,
                    "status": "error", "message": str(e),
                })

    # ── Step 3: Ingest ─────────────────────────────────────────
    # scan_root only finds files directly in "Project Documents/",
    # not in subdirectories like "Protocol/V1/". For the new
    # doc_type/version structure, we walk the filesystem directly
    # for project docs, and use scan_root only for Mails.
    ingest_result = {}
    try:
        all_emails = []

        # ── Scan for emails via scan_root (Mails subfolder) ─────
        mails_dir = project_root / "Mails"
        if mails_dir.exists():
            scanned_emails, extra_docs = scan_root(
                str(mails_dir), include_attachment_bytes=True
            )
            all_emails.extend(scanned_emails)
            print(f"  [CreateWithUpload] Mails scan: {len(scanned_emails)} email(s)")

        # ── Also try scan_root on project_root for flat structure ──
        # (backward compat: files directly in "Project Documents/")
        pdoc_dir = project_root / "Project Documents"
        flat_docs = []
        if pdoc_dir.exists():
            _, flat_docs = scan_root(
                str(project_root), include_attachment_bytes=True
            )
            if flat_docs:
                print(f"  [CreateWithUpload] Flat project docs scan: {len(flat_docs)} doc(s)")

        # ── Walk Project Documents recursively for doc_type/version files ──
        # This catches files in subdirectories like Protocol/V1/spec.pdf
        # that scan_root misses.
        import base64 as _b64, hashlib as _hl
        recursive_doc_files = []
        if pdoc_dir.exists():
            for root_dir, _, fnames in os.walk(pdoc_dir):
                for fn in fnames:
                    if fn.startswith(".") or fn.startswith("_upload_"):
                        continue
                    fpath = Path(root_dir) / fn
                    if not fpath.is_file():
                        continue
                    # Skip files that scan_root already found (direct children)
                    rel = fpath.relative_to(pdoc_dir)
                    if len(rel.parts) <= 1:
                        continue  # direct child, already handled by scan_root
                    # Read file
                    try:
                        raw = fpath.read_bytes()
                        sha = _hl.sha256(raw).hexdigest()
                        b64 = _b64.b64encode(raw).decode("ascii")
                        recursive_doc_files.append({
                            "filename": fn,
                            "rel_path": str(rel),
                            "file_size": len(raw),
                            "content_sha256": sha,
                            "data_b64": b64,
                        })
                    except Exception as e:
                        print(f"  [CreateWithUpload] Read error {fn}: {e}")

        if recursive_doc_files:
            print(f"  [CreateWithUpload] Recursive doc scan: {len(recursive_doc_files)} file(s) in subdirs")

        scanned = all_emails
        scanned_docs = flat_docs  # docs found by scan_root (flat structure)

        emails_stored = 0
        attachments_stored = 0
        project_docs_stored = 0
        project_doc_images_stored = 0
        images_stored = 0
        skipped_dupes = 0

        def _to_recipient_dicts(items):
            out = []
            for s in items or []:
                s = (s or "").strip()
                if not s:
                    continue
                if "@" in s and " " not in s:
                    out.append({"name": "", "email": s.lower()})
                else:
                    out.append({"name": s, "email": ""})
            return out

        with db() as c:
            # ── Emails ──
            for e in scanned:
                scoped_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{pid}:{e.id}"))
                existing = c.execute(
                    "SELECT id FROM emails WHERE id=?", (scoped_id,)
                ).fetchone()
                if existing:
                    skipped_dupes += 1
                    continue

                to_dicts = _to_recipient_dicts(e.recipients)
                cc_dicts = _to_recipient_dicts(e.cc)
                att_dicts = [{"name": a["filename"]} for a in e.attachments]

                c.execute("""
                    INSERT INTO emails
                    (id, project_id, message_id, conversation_id, subject,
                     sender_name, sender_email, date_time, folder,
                     to_list, cc_list, attachments,
                     attachment_names, attachment_count,
                     body_text, extraction_status, added_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'pending',?)
                """, (
                    scoped_id, pid, "", "",
                    e.subject, e.sender_name, e.sender_email, e.date_time,
                    "filesystem",
                    json.dumps(to_dicts), json.dumps(cc_dicts),
                    json.dumps(att_dicts),
                    json.dumps([a["filename"] for a in e.attachments]),
                    len(e.attachments),
                    e.body, now,
                ))
                emails_stored += 1

                for a in e.attachments:
                    att_id = str(uuid.uuid4())
                    c.execute("""
                        INSERT INTO attachment_contents
                        (id, project_id, email_id, filename, file_size,
                         data_b64, content_sha256,
                         extraction_status, added_at)
                        VALUES (?,?,?,?,?,?,?,'pending',?)
                    """, (
                        att_id, pid, scoped_id, a["filename"], a["size"],
                        a["data_b64"], a["content_sha256"], now,
                    ))
                    attachments_stored += 1

                for img in (e.images or []):
                    img_id = str(uuid.uuid4())
                    c.execute("""
                        INSERT INTO email_images
                        (id, project_id, email_id, sha256, page_num,
                         image_index, width, height, caption, context,
                         png_b64, extraction_status, added_at)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?, 'pending', ?)
                    """, (
                        img_id, pid, scoped_id,
                        img["sha256"], img.get("page_num", 0),
                        img.get("image_index", 0),
                        img.get("width", 0), img.get("height", 0),
                        img.get("caption", ""), img.get("context", ""),
                        img["png_b64"], now,
                    ))
                    images_stored += 1

            # ── Project documents ──
            for d in scanned_docs:
                scoped_doc_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{pid}:{d.id}"))
                existing_doc = c.execute(
                    "SELECT id FROM project_documents WHERE id=?",
                    (scoped_doc_id,)
                ).fetchone()
                if existing_doc:
                    skipped_dupes += 1
                    continue

                # Look up doc_type and version from stored metadata
                file_meta_doc_type = ""
                file_meta_version = "v1"
                for sfn, sdt, sv in stored_file_metadata:
                    if sfn == d.filename:
                        file_meta_doc_type = sdt
                        file_meta_version = sv
                        break

                c.execute("""
                    INSERT INTO project_documents
                    (id, project_id, filename, doc_type, version,
                     file_size, data_b64,
                     content_sha256, extraction_status, added_at)
                    VALUES (?,?,?,?,?,?,?,?, 'pending', ?)
                """, (
                    scoped_doc_id, pid, d.filename,
                    file_meta_doc_type, file_meta_version,
                    d.file_size, d.data_b64, d.content_sha256, now,
                ))
                project_docs_stored += 1

                for img in (d.images or []):
                    pdimg_natural_id = (
                        f"{scoped_doc_id}:{img['sha256']}:"
                        f"{img['page_num']}:{img['image_index']}"
                    )
                    pdimg_id = str(uuid.uuid5(uuid.NAMESPACE_URL, pdimg_natural_id))
                    existing_img = c.execute(
                        "SELECT id FROM project_doc_images WHERE id=?",
                        (pdimg_id,)
                    ).fetchone()
                    if existing_img:
                        continue
                    c.execute("""
                        INSERT INTO project_doc_images
                        (id, project_id, project_doc_id, page_num, image_index,
                         sha256, width, height, caption, context, png_b64,
                         extraction_status, added_at)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?, 'pending', ?)
                    """, (
                        pdimg_id, pid, scoped_doc_id,
                        img["page_num"], img["image_index"],
                        img["sha256"], img.get("width", 0), img.get("height", 0),
                        img.get("caption", ""), img.get("context", ""),
                        img.get("png_b64", ""), now,
                    ))
                    project_doc_images_stored += 1

            # ── Recursive project doc files (from subdirectories) ──
            for rdf in recursive_doc_files:
                # Include rel_path so same file in V1 vs V2 gets different IDs
                natural_id = f"{pid}:pdoc:{rdf['content_sha256']}:{rdf['rel_path']}"
                scoped_doc_id = str(uuid.uuid5(uuid.NAMESPACE_URL, natural_id))
                existing_doc = c.execute(
                    "SELECT id FROM project_documents WHERE id=?",
                    (scoped_doc_id,)
                ).fetchone()
                if existing_doc:
                    skipped_dupes += 1
                    continue

                file_meta_doc_type = ""
                file_meta_version = "v1"
                for sfn, sdt, sv in stored_file_metadata:
                    if sfn == rdf["filename"]:
                        file_meta_doc_type = sdt
                        file_meta_version = sv
                        break

                c.execute("""
                    INSERT INTO project_documents
                    (id, project_id, filename, doc_type, version,
                     file_size, data_b64,
                     content_sha256, extraction_status, added_at)
                    VALUES (?,?,?,?,?,?,?,?, 'pending', ?)
                """, (
                    scoped_doc_id, pid, rdf["filename"],
                    file_meta_doc_type, file_meta_version,
                    rdf["file_size"], rdf["data_b64"],
                    rdf["content_sha256"], now,
                ))
                project_docs_stored += 1

                if rdf["filename"].lower().endswith(".pdf"):
                    try:
                        from folder_ingest import _extract_pdf_images
                        # _extract_pdf_images takes a file path, not bytes
                        # Write to temp file, extract, clean up
                        import tempfile as _tf
                        raw_bytes = _b64.b64decode(rdf["data_b64"])
                        with _tf.NamedTemporaryFile(suffix=".pdf", delete=False) as tmp:
                            tmp.write(raw_bytes)
                            tmp_path = tmp.name
                        try:
                            pdf_images = _extract_pdf_images(tmp_path)
                        finally:
                            os.unlink(tmp_path)
                        for img in pdf_images:
                            pdimg_nid = f"{scoped_doc_id}:{img['sha256']}:{img['page_num']}:{img['image_index']}"
                            pdimg_id = str(uuid.uuid5(uuid.NAMESPACE_URL, pdimg_nid))
                            if c.execute("SELECT id FROM project_doc_images WHERE id=?", (pdimg_id,)).fetchone():
                                continue
                            c.execute("""
                                INSERT INTO project_doc_images
                                (id, project_id, project_doc_id, page_num, image_index,
                                 sha256, width, height, caption, context, png_b64,
                                 extraction_status, added_at)
                                VALUES (?,?,?,?,?,?,?,?,?,?,?, 'pending', ?)
                            """, (pdimg_id, pid, scoped_doc_id,
                                  img["page_num"], img["image_index"],
                                  img["sha256"], img.get("width", 0), img.get("height", 0),
                                  img.get("caption", ""), img.get("context", ""),
                                  img.get("png_b64", ""), now))
                            project_doc_images_stored += 1
                    except Exception as img_err:
                        print(f"  [CreateWithUpload] PDF image extract: {img_err}")


        ingest_result = {
            "emails_stored": emails_stored,
            "attachments_stored": attachments_stored,
            "project_docs_stored": project_docs_stored,
            "project_doc_images_stored": project_doc_images_stored,
            "images_stored": images_stored,
            "skipped_duplicates": skipped_dupes,
        }
        print(f"  [CreateWithUpload] Ingest: {ingest_result}")

    except Exception as e:
        print(f"  [CreateWithUpload] Ingest error: {e}")
        import traceback; traceback.print_exc()
        ingest_result = {"error": str(e)}

    # ── Step 4: Auto-start KG generation ────────────────────────
    def _auto_generate():
        try:
            # Call the generate endpoint internally via HTTP
            # This reuses all the existing generation logic (locking,
            # status tracking, phase management) without duplicating it.
            token = request.headers.get("authorization", "")
            r = http.post(
                f"http://localhost:8000/projects/{pid}/generate",
                headers={"Authorization": token},
                timeout=10,
            )
            if r.ok:
                print(f"  [CreateWithUpload] Auto-generation started for {pid[:8]}")
            else:
                print(f"  [CreateWithUpload] Auto-generate trigger: {r.status_code} {r.text[:200]}")
        except Exception as e:
            print(f"  [CreateWithUpload] Auto-generate error: {e}")

    bg.add_task(_auto_generate)

    if is_existing:
        new_items = (ingest_result.get("emails_stored", 0) +
                     ingest_result.get("project_docs_stored", 0))
        return {
            "id": pid,
            "name": pname,
            "mode": "add_files",
            "folder_path": str(project_root),
            "files": file_results,
            "total_extracted": total_extracted,
            "ingest": ingest_result,
            "status": "added_and_regenerating" if new_items > 0 else "no_new_items",
            "message": (
                f"{total_extracted} file(s) added to '{pname}'. "
                + ("Incremental KG generation started — only new items will be processed."
                   if new_items > 0
                   else "All files were duplicates — no generation needed.")
            ),
        }
    else:
        return {
            "id": pid,
            "name": pname,
            "mode": "create",
            "owner_name": owner_name.strip() if isinstance(owner_name, str) else "",
            "folder_path": str(project_root),
            "created_at": now,
            "files": file_results,
            "total_extracted": total_extracted,
            "ingest": ingest_result,
            "status": "created_and_generating",
            "message": (
                f"Project '{pname}' created. "
                f"{total_extracted} file(s) processed. "
                f"KG generation started automatically."
            ),
        }


@app.delete("/projects/{pid}")
def delete_project(pid: str, user: dict = Depends(get_current_user)):
    """Delete project: SQLite + Neo4j + LanceDB + FS blobs."""
    require_project(pid, user["id"])

    # Fetch blob paths first if FS mode
    blob_paths_to_clean: list[str] = []
    with db() as c:
        rows = c.execute(
            "SELECT blob_path FROM attachment_contents "
            "WHERE project_id=? AND blob_path IS NOT NULL AND blob_path != ''",
            (pid,)
        ).fetchall()
        blob_paths_to_clean = [r["blob_path"] for r in rows]

        c.execute("DELETE FROM attachment_contents WHERE project_id=?", (pid,))
        c.execute("DELETE FROM emails WHERE project_id=?", (pid,))
        c.execute("DELETE FROM pending_pushes WHERE project_id=?", (pid,))
        c.execute("DELETE FROM projects WHERE id=?", (pid,))

    # Clean up FS blobs (best-effort)
    for p in blob_paths_to_clean:
        try:
            Path(p).unlink(missing_ok=True)
        except Exception:
            pass
    try:
        shutil.rmtree(BLOB_DIR / pid, ignore_errors=True)
    except Exception:
        pass

    # Clean up graph + vectors
    try:
        kg.delete_project(pid)
    except Exception as e:
        print(f"  [Delete] KG/Vector cleanup warning: {e}")

    return {"ok": True, "deleted": pid}


@app.delete("/projects/{pid}/project-doc/{doc_id}")
def delete_project_doc(pid: str, doc_id: str,
                       user: dict = Depends(get_current_user)):
    """
    Delete a project document and ALL duplicate entries (same filename)
    from the knowledge base + remove physical file from disk.
    After this call, the file completely disappears from GET /files.
    """
    require_project(pid, user["id"])

    with db() as c:
        doc = c.execute(
            "SELECT id, filename, content_sha256 FROM project_documents WHERE id=? AND project_id=?",
            (doc_id, pid)
        ).fetchone()
        if not doc:
            raise HTTPException(404, "Project document not found")

        filename = doc["filename"]
        sha = doc["content_sha256"] or ""

        # Find ALL duplicate entries (same filename or same content hash)
        all_doc_ids = []
        dupes = c.execute(
            "SELECT id FROM project_documents WHERE project_id=? AND (filename=? OR content_sha256=?)",
            (pid, filename, sha)
        ).fetchall()
        all_doc_ids = [d["id"] for d in dupes]
        if doc_id not in all_doc_ids:
            all_doc_ids.append(doc_id)

        print(f"  [Delete] Removing '{filename}' — {len(all_doc_ids)} DB entry(ies)")

        # Delete all duplicate entries from SQLite
        for did in all_doc_ids:
            c.execute("DELETE FROM project_doc_images WHERE project_doc_id=? AND project_id=?", (did, pid))
            c.execute("DELETE FROM project_documents WHERE id=?", (did,))

    # Clean up Neo4j for all entries
    try:
        with kg.driver.session() as s:
            for did in all_doc_ids:
                s.run("MATCH (i:ProjectDocImage {project_doc_id:$did, project_id:$pid}) DETACH DELETE i",
                      did=did, pid=pid)
                s.run("MATCH (d:ProjectDocument {id:$did, project_id:$pid}) DETACH DELETE d",
                      did=did, pid=pid)
    except Exception as e:
        print(f"  [Delete] Neo4j cleanup: {e}")

    # Clean up LanceDB for all entries
    try:
        tbl = kg.vstore.db.open_table(kg.vstore.ATT_TABLE)
        for did in all_doc_ids:
            try:
                tbl.delete(f"project_id = '{pid}' AND attachment_id = '{did}'")
            except Exception:
                pass
        print(f"  [Delete] LanceDB chunks removed for {len(all_doc_ids)} entry(ies)")
    except Exception as e:
        print(f"  [Delete] LanceDB cleanup: {e}")

    # Delete ALL physical copies from disk
    deleted_files = []
    try:
        with db() as c:
            proj = c.execute("SELECT name FROM projects WHERE id=?", (pid,)).fetchone()
        if proj:
            safe_name = "".join(
                ch if ch.isalnum() or ch in " _-.()" else "_"
                for ch in (proj["name"] or "")
            ).strip()
            project_root = UPLOAD_BASE_PATH / safe_name
            if project_root.exists():
                for root_dir, _, fnames in os.walk(project_root):
                    if filename in fnames:
                        fpath = Path(root_dir) / filename
                        fpath.unlink(missing_ok=True)
                        deleted_files.append(str(fpath))
                        print(f"  [Delete] File removed: {fpath}")
    except Exception as e:
        print(f"  [Delete] Disk cleanup: {e}")

    print(f"  [Delete] Project doc '{filename}' fully removed from project {pid[:8]}")
    return {
        "ok": True,
        "deleted_doc": doc_id,
        "filename": filename,
        "duplicates_removed": len(all_doc_ids),
        "files_removed_from_disk": len(deleted_files),
    }


@app.delete("/projects/{pid}/email/{email_id}")
def delete_email(pid: str, email_id: str,
                 user: dict = Depends(get_current_user)):
    """
    Delete a single email and all its derived artifacts:
      - SQLite: email row + attachment_contents rows + email_images rows
      - Neo4j: Email node + related Person/Decision/Query/ActionItem edges
      - LanceDB: email body chunks + attachment chunks + image chunks

    The rest of the knowledge base remains untouched.
    """
    require_project(pid, user["id"])

    with db() as c:
        # Verify email exists
        email = c.execute(
            "SELECT id, subject FROM emails WHERE id=? AND project_id=?",
            (email_id, pid)
        ).fetchone()
        if not email:
            raise HTTPException(404, "Email not found")

        subject = email["subject"] or "(no subject)"

        # Get attachment IDs and filenames for cleanup
        atts = c.execute(
            "SELECT id, filename FROM attachment_contents WHERE email_id=? AND project_id=?",
            (email_id, pid)
        ).fetchall()
        att_ids = [r["id"] for r in atts]
        att_filenames = [r["filename"] for r in atts if r["filename"]]

        # Get image IDs for LanceDB cleanup
        img_ids = [r["id"] for r in c.execute(
            "SELECT id FROM email_images WHERE email_id=? AND project_id=?",
            (email_id, pid)
        ).fetchall()]

        # Delete in dependency order
        c.execute("DELETE FROM email_images WHERE email_id=? AND project_id=?",
                  (email_id, pid))
        c.execute("DELETE FROM attachment_contents WHERE email_id=? AND project_id=?",
                  (email_id, pid))
        c.execute("DELETE FROM emails WHERE id=? AND project_id=?",
                  (email_id, pid))

    # Clean up Neo4j — delete email node and all connected relationships
    try:
        with kg.driver.session() as s:
            # Delete inline images
            s.run("""
                MATCH (i:InlineImage {email_id:$eid, project_id:$pid})
                DETACH DELETE i
            """, eid=email_id, pid=pid)
            # Delete document content nodes
            s.run("""
                MATCH (d:DocumentContent {email_id:$eid, project_id:$pid})
                DETACH DELETE d
            """, eid=email_id, pid=pid)
            # Delete the email node (cascades to Person/Decision/Query edges)
            s.run("""
                MATCH (e:Email {id:$eid})
                WHERE e.project_id = $pid
                DETACH DELETE e
            """, eid=email_id, pid=pid)
    except Exception as e:
        print(f"  [Delete] Neo4j cleanup for email {email_id[:8]}: {e}")

    # Clean up LanceDB
    try:
        # Delete email body chunks
        kg.vstore.delete_email(pid, email_id)

        # Delete attachment chunks
        tbl = kg.vstore.db.open_table(kg.vstore.ATT_TABLE)
        for att_id in att_ids:
            try:
                tbl.delete(f"project_id = '{pid}' AND attachment_id = '{att_id}'")
            except Exception:
                pass

        # Delete image chunks
        for img_id in img_ids:
            try:
                tbl.delete(f"project_id = '{pid}' AND attachment_id = '{img_id}'")
            except Exception:
                pass

        print(f"  [Delete] LanceDB chunks removed for email {email_id[:8]}")
    except Exception as e:
        print(f"  [Delete] LanceDB cleanup for email {email_id[:8]}: {e}")

    print(f"  [Delete] Email '{subject}' removed from project {pid[:8]}")

    # Delete physical email folder from disk
    deleted_files = 0
    try:
        with db() as c:
            proj = c.execute("SELECT name FROM projects WHERE id=?", (pid,)).fetchone()
        if proj:
            safe_name = "".join(
                ch if ch.isalnum() or ch in " _-.()" else "_"
                for ch in (proj["name"] or "")
            ).strip()
            project_root = UPLOAD_BASE_PATH / safe_name
            mails_dir = project_root / "Mails"
            if mails_dir.exists():
                # Find and delete files matching this email
                email_fname = f"Email_{subject.replace(':', '-')}.pdf" if subject else ""
                for root_dir, dirs, fnames in os.walk(mails_dir):
                    for fn in fnames:
                        # Delete email PDF and attachment files in the email's folder
                        fpath = Path(root_dir) / fn
                        # Match by email filename or by attachment filenames
                        if fn in att_filenames or (email_fname and fn.lower().startswith("email_")):
                            # Check if this folder matches the email subject
                            folder_name = Path(root_dir).name
                            if subject and (subject.replace(":", "-").replace(":", "- ") in folder_name
                                          or subject.replace(":", "").strip().lower() in folder_name.lower()):
                                fpath.unlink(missing_ok=True)
                                deleted_files += 1
                                print(f"  [Delete] File removed: {fpath}")
    except Exception as e:
        print(f"  [Delete] Disk cleanup: {e}")

    return {
        "ok": True,
        "deleted_email": email_id,
        "subject": subject,
        "attachments_removed": len(att_ids),
        "images_removed": len(img_ids),
        "files_removed_from_disk": deleted_files,
    }


@app.delete("/projects/{pid}/attachment/{att_id}")
def delete_attachment(pid: str, att_id: str,
                      user: dict = Depends(get_current_user)):
    """
    Delete a single attachment WITHOUT deleting its parent email.
    Removes: SQLite attachment row, Neo4j DocumentContent node,
    LanceDB attachment chunks, physical file from disk.
    The parent email and other attachments remain intact.
    """
    require_project(pid, user["id"])

    with db() as c:
        att = c.execute(
            "SELECT id, email_id, filename FROM attachment_contents WHERE id=? AND project_id=?",
            (att_id, pid)
        ).fetchone()
        if not att:
            raise HTTPException(404, "Attachment not found")

        att_filename = att["filename"]
        email_id = att["email_id"]

        # Delete attachment from SQLite
        c.execute("DELETE FROM attachment_contents WHERE id=?", (att_id,))

    # Clean up Neo4j — delete DocumentContent node for this attachment
    try:
        with kg.driver.session() as s:
            s.run("""
                MATCH (d:DocumentContent {id:$aid, project_id:$pid})
                DETACH DELETE d
            """, aid=att_id, pid=pid)
    except Exception as e:
        print(f"  [Delete] Neo4j cleanup for attachment {att_id[:8]}: {e}")

    # Clean up LanceDB
    try:
        tbl = kg.vstore.db.open_table(kg.vstore.ATT_TABLE)
        tbl.delete(f"project_id = '{pid}' AND attachment_id = '{att_id}'")
        print(f"  [Delete] LanceDB chunks removed for attachment {att_id[:8]}")
    except Exception as e:
        print(f"  [Delete] LanceDB cleanup for attachment {att_id[:8]}: {e}")

    # Delete physical file from disk
    try:
        with db() as c:
            proj = c.execute("SELECT name FROM projects WHERE id=?", (pid,)).fetchone()
        if proj:
            safe_name = "".join(
                ch if ch.isalnum() or ch in " _-.()" else "_"
                for ch in (proj["name"] or "")
            ).strip()
            project_root = UPLOAD_BASE_PATH / safe_name
            if project_root.exists():
                for root_dir, _, fnames in os.walk(project_root / "Mails"):
                    if att_filename in fnames:
                        fpath = Path(root_dir) / att_filename
                        fpath.unlink(missing_ok=True)
                        print(f"  [Delete] Attachment file removed: {fpath}")
                        break
    except Exception as e:
        print(f"  [Delete] Disk cleanup: {e}")

    print(f"  [Delete] Attachment '{att_filename}' removed (email {email_id[:8]} kept)")
    return {
        "ok": True,
        "deleted_attachment": att_id,
        "filename": att_filename,
        "parent_email_kept": True,
        "parent_email_id": email_id,
    }


@app.post("/projects/{pid}/emails/batch")
def add_emails(pid: str, body: BatchIn, user: dict = Depends(get_current_user)):
    """
    Dedup strategy:
      1. If messageId is present — dedup by (project_id, message_id).
         Agent normally supplies these, but the push model sometimes sends
         them empty if the user drag-selected from the UI without fetching
         them first.
      2. If messageId is empty — fall back to a content fingerprint:
         sha256(sender_email | date_time | subject | body[:500]).
         This catches the Outlook-subject-match-duplicates case where the
         agent pushes 9 copies of "RE: Same thread subject" because every
         reply shares a subject line.
    """
    import hashlib
    require_project(pid, user["id"])
    added = []
    skipped_dupes = 0

    def _fingerprint(sender_email: str, date_time: str,
                     subject: str, body: str) -> str:
        h = hashlib.sha256()
        h.update((sender_email or "").lower().strip().encode())
        h.update(b"|")
        h.update((date_time or "").strip().encode())
        h.update(b"|")
        h.update((subject or "").strip().encode())
        h.update(b"|")
        h.update((body or "")[:500].encode(errors="ignore"))
        return h.hexdigest()[:32]

    with db() as c:
        for e in body.emails:
            eid = str(uuid.uuid4())
            att_names = list(set(
                [a.name for a in e.attachments if a.name] +
                (e.attachmentNames or [])
            ))
            att_count = max(e.attachmentCount or 0, len(att_names))

            # Path 1: Dedup by messageId — upgrade body if newer ingest is longer
            if e.messageId:
                exists = c.execute(
                    "SELECT id, length(body_text) as body_len FROM emails "
                    "WHERE project_id=? AND message_id=?",
                    (pid, e.messageId)
                ).fetchone()
                if exists:
                    new_len = len(e.bodyText or "")
                    old_len = exists["body_len"] or 0
                    if new_len > old_len:
                        c.execute(
                            "UPDATE emails SET body_text=? WHERE id=?",
                            (e.bodyText, exists["id"])
                        )
                        print(f"  [Batch] Updated body for: {(e.subject or '')[:40]} "
                              f"({old_len}→{new_len} chars)")
                    skipped_dupes += 1
                    continue

            # Path 2: Fallback fingerprint dedup. We store the fingerprint
            # in conversation_id if unused; otherwise as a prefix in message_id.
            # Simpler: just query by (sender, date, subject) — unique enough.
            fp = _fingerprint(e.senderEmail, e.dateTime or "",
                              e.subject or "", e.bodyText or "")

            exists_fp = c.execute("""
                SELECT id FROM emails
                WHERE project_id = ?
                  AND sender_email = ?
                  AND date_time    = ?
                  AND subject      = ?
                  AND substr(body_text, 1, 500) = ?
                LIMIT 1
            """, (pid, e.senderEmail or "", e.dateTime or "",
                  e.subject or "", (e.bodyText or "")[:500])).fetchone()
            if exists_fp:
                print(f"  [Batch] Content-fp dedup: {(e.subject or '')[:40]}")
                skipped_dupes += 1
                continue

            c.execute("""
                INSERT OR IGNORE INTO emails
                (id,project_id,message_id,conversation_id,subject,sender_name,
                 sender_email,date_time,body_text,to_list,cc_list,attachments,
                 attachment_names,attachment_count,folder,added_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (eid, pid, e.messageId, e.conversationId,
                  e.subject, e.senderName, e.senderEmail,
                  e.dateTime, e.bodyText,
                  json.dumps([r.dict() for r in e.to]),
                  json.dumps([r.dict() for r in e.cc]),
                  json.dumps([a.dict() for a in e.attachments if a.name]),
                  json.dumps(att_names),
                  att_count, e.folder,
                  datetime.utcnow().isoformat()))
            added.append(eid)

    if skipped_dupes:
        print(f"  [Batch] Inserted {len(added)}, deduped {skipped_dupes}")
    return {"added": len(added),
            "deduped": skipped_dupes,
            "email_sqlite_ids": added}


@app.post("/projects/{pid}/attachments/store")
def store_attachments(pid: str, body: AttachmentStoreIn,
                      user: dict = Depends(get_current_user)):
    """Store attachment bytes pushed from the Windows agent."""
    import base64, hashlib
    require_project(pid, user["id"])
    stored   = 0
    email_id = body.email_id

    with db() as c:
        if not email_id:
            if body.message_id:
                row = c.execute(
                    "SELECT id FROM emails WHERE project_id=? AND message_id=? LIMIT 1",
                    (pid, body.message_id)
                ).fetchone()
                if row:
                    email_id = row["id"]

            if not email_id and body.email_subject:
                row = c.execute("""
                    SELECT id FROM emails
                    WHERE project_id=? AND subject=?
                      AND (sender_email=? OR ?='')
                    LIMIT 1
                """, (pid, body.email_subject, body.email_sender,
                      body.email_sender)).fetchone()
                if row:
                    email_id = row["id"]

            if not email_id and body.email_subject:
                row = c.execute("""
                    SELECT id FROM emails
                    WHERE project_id=? AND subject LIKE ?
                    LIMIT 1
                """, (pid, f"%{body.email_subject[:30]}%")).fetchone()
                if row:
                    email_id = row["id"]

        if not email_id:
            return {"stored": 0, "error": "email not found"}

        for att in body.attachments:
            filename = att.get("filename", "")
            data_b64 = att.get("data_b64", "")
            if not filename or not data_b64:
                continue

            # SHA-256 on raw bytes
            try:
                raw = base64.b64decode(data_b64)
                sha = hashlib.sha256(raw).hexdigest()
            except Exception:
                sha = ""

            acid = str(uuid.uuid4())
            db_b64, blob_path = store_attachment_blob(pid, acid, data_b64)

            c.execute("""
                INSERT OR IGNORE INTO attachment_contents
                (id, email_id, project_id, filename, file_size, data_b64,
                 blob_path, content_sha256, extraction_status, added_at)
                VALUES (?,?,?,?,?,?,?,?,'pending',?)
            """, (acid, email_id, pid, filename,
                  att.get("size", 0) or 0, db_b64,
                  blob_path, sha,
                  datetime.utcnow().isoformat()))
            stored += 1

    return {"stored": stored}


# ══════════════════════════════════════════════════════════════
#  FOLDER INGEST (new in v3.1 — replaces Windows-agent push model)
# ══════════════════════════════════════════════════════════════
# Users export their emails from Outlook as XPS/OXPS (Save as XPS, or
# "Save as PDF" for the email, then place attachments in the same
# folder). The folder structure is:
#
#   <root>/<DateFolder>/Email_<any>.oxps     ← the email
#   <root>/<DateFolder>/<attachment1>.pdf
#   <root>/<DateFolder>/<attachment2>.docx
#
# The root is typically an SMB share mounted on the Ubuntu server, so
# no Windows agent / push / retry queue / timeouts are needed — we
# just walk the filesystem.

class FolderIngestIn(BaseModel):
    root_path: str
    # Optional: ingest only specific folder names (e.g. ["05Mar2026"]).
    # If empty/omitted, ingest every folder containing an Email_*.oxps.
    only_folders: Optional[List[str]] = None


@app.post("/projects/{pid}/ingest-from-folder")
def ingest_from_folder(pid: str, body: FolderIngestIn,
                       user: dict = Depends(get_current_user)):
    """
    Scan a filesystem root (SMB mount, local dir, whatever) and ingest
    every email folder found. This stores emails + attachment blobs in
    SQLite so the subsequent /generate call can extract + embed them.

    Returns a summary; actual scanning is synchronous because
    filesystem IO is fast compared to the LLM extraction phase.
    For tens of thousands of emails you'd want async, but for the
    normal case of a few dozen to a few hundred this is fine.
    """
    require_project(pid, user["id"])

    try:
        scanned, scanned_docs = scan_root(body.root_path, include_attachment_bytes=True)
    except FileNotFoundError as e:
        raise HTTPException(404, str(e))
    except NotADirectoryError as e:
        raise HTTPException(400, str(e))
    except Exception as e:
        raise HTTPException(500, f"Scan failed: {e}")

    # Optional narrowing
    if body.only_folders:
        wanted = {f.strip() for f in body.only_folders if f.strip()}
        scanned = [e for e in scanned if e.folder_name in wanted]
        # Note: project documents are NOT filtered by only_folders. The
        # special bucket folder is identified by name, not date, so the
        # narrowing semantics don't apply. If a caller wants to skip
        # project doc ingest entirely, they should clear the bucket
        # before invoking ingest.

    if not scanned and not scanned_docs:
        return {
            "root_path":               body.root_path,
            "emails_found":            0,
            "emails_stored":           0,
            "attachments_stored":      0,
            "images_stored":           0,
            "project_docs_stored":     0,
            "project_doc_images_stored": 0,
            "skipped_duplicates":      0,
        }

    # ── Insert emails (skip duplicates via content-fingerprint) ───
    emails_stored             = 0
    attachments_stored        = 0
    project_docs_stored       = 0
    project_doc_images_stored = 0
    images_stored             = 0
    skipped_dupes             = 0
    now_iso                   = datetime.utcnow().isoformat()

    with db() as c:
        for e in scanned:
            # Each project gets its OWN copy of every email, even when
            # multiple projects scan the same source folder. The parser
            # produces a content-stable fingerprint (`e.id` = UUIDv5 of
            # folder+subject+sent), but the SQLite primary key on emails
            # is global, so we re-derive a per-project id by hashing
            # (project_id + parsed_id) into another UUIDv5. This keeps
            # idempotence within a project (re-ingesting the same folder
            # into the same project skips duplicates) while letting two
            # projects run independently against the same source.
            scoped_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{pid}:{e.id}"))

            existing = c.execute(
                "SELECT id FROM emails WHERE id=?",
                (scoped_id,)
            ).fetchone()
            if existing:
                skipped_dupes += 1
                continue

            # ── Convert the parser output to the shape graph_builder expects ──
            # graph_builder._extract() reads to_list/cc_list as JSON arrays of
            # dicts like [{"name": "...", "email": "..."}]. Our OXPS parser
            # produces flat strings because the Outlook PDF export doesn't
            # always give us a clean name/email split. We normalize here:
            # if the string contains '@' we treat it as an email; otherwise
            # as a display name with no address.
            def _to_recipient_dicts(items):
                out = []
                for s in items or []:
                    s = (s or "").strip()
                    if not s:
                        continue
                    if "@" in s and " " not in s:
                        out.append({"name": "", "email": s.lower()})
                    else:
                        out.append({"name": s, "email": ""})
                return out

            to_dicts = _to_recipient_dicts(e.recipients)
            cc_dicts = _to_recipient_dicts(e.cc)

            # graph_builder.build_attachment_graph reads `attachments` as
            # a JSON array of dicts with a "name" key. `attachment_names`
            # stays as a flat list of filename strings.
            att_dicts = [{"name": a["filename"]} for a in e.attachments]

            c.execute("""
                INSERT INTO emails
                (id, project_id, message_id, conversation_id, subject,
                 sender_name, sender_email, date_time, folder,
                 to_list, cc_list, attachments,
                 attachment_names, attachment_count,
                 body_text, added_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (
                scoped_id, pid, "", "",
                e.subject, e.sender_name, e.sender_email, e.date_time,
                "filesystem",
                json.dumps(to_dicts),
                json.dumps(cc_dicts),
                json.dumps(att_dicts),
                json.dumps([a["filename"] for a in e.attachments]),
                len(e.attachments),
                e.body,
                now_iso,
            ))
            emails_stored += 1

            # Attachments — store blob + metadata
            for a in e.attachments:
                att_id = str(uuid.uuid4())
                c.execute("""
                    INSERT INTO attachment_contents
                    (id, project_id, email_id, filename, file_size,
                     data_b64, content_sha256,
                     extraction_status, added_at)
                    VALUES (?,?,?,?,?,?,?,'pending',?)
                """, (
                    att_id, pid, scoped_id, a["filename"], a["size"],
                    a["data_b64"],
                    a["content_sha256"],
                    now_iso,
                ))
                attachments_stored += 1

            # Inline images (PDF emails only) — store with caption + context.
            # The vision model runs in Phase 3 of generate(), not here, so
            # we mark these 'pending' until the graph builder processes them.
            for img in (e.images or []):
                img_id = str(uuid.uuid4())
                c.execute("""
                    INSERT INTO email_images
                    (id, project_id, email_id, sha256, page_num,
                     image_index, width, height, caption, context,
                     png_b64, extraction_status, added_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?, 'pending', ?)
                """, (
                    img_id, pid, scoped_id,
                    img["sha256"],
                    img.get("page_num", 0),
                    img.get("image_index", 0),
                    img.get("width", 0),
                    img.get("height", 0),
                    img.get("caption", ""),
                    img.get("context", ""),
                    img["png_b64"],
                    now_iso,
                ))
                images_stored += 1

        # ── Project documents — separate from the email loop ────────────
        # We dedup inside the project by deterministic id (folder+filename
        # hash) so re-ingesting the same Project Documents folder into the
        # same project is idempotent. Same scoping pattern as emails:
        # each project keeps its own copy.
        for d in scanned_docs:
            scoped_doc_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{pid}:{d.id}"))

            existing_doc = c.execute(
                "SELECT id FROM project_documents WHERE id=?",
                (scoped_doc_id,)
            ).fetchone()
            if existing_doc:
                skipped_dupes += 1
                continue

            c.execute("""
                INSERT INTO project_documents
                (id, project_id, filename, file_size, data_b64,
                 content_sha256, extraction_status, added_at)
                VALUES (?,?,?,?,?,?, 'pending', ?)
            """, (
                scoped_doc_id, pid, d.filename, d.file_size,
                d.data_b64, d.content_sha256, now_iso,
            ))
            project_docs_stored += 1

            # ── Project doc images ─────────────────────────────────
            # Per-image scoping uses the scoped doc id + image SHA so
            # re-ingest is idempotent on a per-image basis. Same
            # design as email_images.
            for img in (d.images or []):
                pdimg_natural_id = (
                    f"{scoped_doc_id}:{img['sha256']}:"
                    f"{img['page_num']}:{img['image_index']}"
                )
                pdimg_id = str(uuid.uuid5(uuid.NAMESPACE_URL, pdimg_natural_id))

                existing_img = c.execute(
                    "SELECT id FROM project_doc_images WHERE id=?",
                    (pdimg_id,)
                ).fetchone()
                if existing_img:
                    continue

                c.execute("""
                    INSERT INTO project_doc_images
                    (id, project_id, project_doc_id, page_num, image_index,
                     sha256, width, height, caption, context, png_b64,
                     extraction_status, added_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?, 'pending', ?)
                """, (
                    pdimg_id, pid, scoped_doc_id,
                    img["page_num"], img["image_index"],
                    img["sha256"], img.get("width", 0), img.get("height", 0),
                    img.get("caption", ""), img.get("context", ""),
                    img.get("png_b64", ""),
                    now_iso,
                ))
                project_doc_images_stored += 1

    print(f"  [FolderIngest] root={body.root_path} "
          f"emails={emails_stored} attachments={attachments_stored} "
          f"images={images_stored} project_docs={project_docs_stored} "
          f"project_doc_images={project_doc_images_stored} "
          f"skipped_duplicates={skipped_dupes}")

    return {
        "root_path":               body.root_path,
        "emails_found":            len(scanned),
        "emails_stored":           emails_stored,
        "attachments_stored":      attachments_stored,
        "images_stored":           images_stored,
        "project_docs_found":      len(scanned_docs),
        "project_docs_stored":     project_docs_stored,
        "project_doc_images_stored": project_doc_images_stored,
        "skipped_duplicates":      skipped_dupes,
        "details": [
            {
                "folder_name":      e.folder_name,
                "subject":          e.subject,
                "sender":           e.sender_email,
                "date_time":        e.date_time,
                "attachment_count": len(e.attachments),
            }
            for e in scanned
        ],
        # Separate breakdown for project docs — they don't have
        # subjects/senders/dates, just filenames + sizes
        "project_docs": [
            {
                "filename":       d.filename,
                "size":           d.file_size,
                "content_sha256": d.content_sha256,
            }
            for d in scanned_docs
        ],
    }


@app.post("/projects/{pid}/preview-folder")
def preview_folder(pid: str, body: FolderIngestIn,
                   user: dict = Depends(get_current_user)):
    """
    Dry-run: scan the folder but don't store anything. Returns the same
    shape as ingest-from-folder's 'details' field. Lets the frontend
    show the user what will be ingested before committing.

    Attachment bytes are NOT loaded — only filenames/sizes/hashes.
    """
    require_project(pid, user["id"])
    try:
        scanned, scanned_docs = scan_root(body.root_path, include_attachment_bytes=False)
    except FileNotFoundError as e:
        raise HTTPException(404, str(e))
    except NotADirectoryError as e:
        raise HTTPException(400, str(e))
    except Exception as e:
        raise HTTPException(500, f"Scan failed: {e}")

    if body.only_folders:
        wanted = {f.strip() for f in body.only_folders if f.strip()}
        scanned = [e for e in scanned if e.folder_name in wanted]

    return {
        "root_path":         body.root_path,
        "emails_found":      len(scanned),
        "project_docs_found": len(scanned_docs),
        "emails": [
            {
                "id":               e.id,
                "folder_name":      e.folder_name,
                "email_file":       e.email_file,
                "subject":          e.subject,
                "sender_name":      e.sender_name,
                "sender_email":     e.sender_email,
                "recipients":       e.recipients,
                "cc":               e.cc,
                "date_time":        e.date_time,
                "date_raw":         e.date_raw,
                "body_preview":     (e.body[:300] + "…") if len(e.body) > 300 else e.body,
                "body_chars":       len(e.body),
                "attachments":      [
                    {"filename": a["filename"], "size": a["size"],
                     "sha256": a["content_sha256"]}
                    for a in e.attachments
                ],
            }
            for e in scanned
        ],
        "project_docs": [
            {
                "id":             d.id,
                "filename":       d.filename,
                "size":           d.file_size,
                "content_sha256": d.content_sha256,
            }
            for d in scanned_docs
        ],
    }


# ══════════════════════════════════════════════════════════════
#  GENERATION
# ══════════════════════════════════════════════════════════════

@app.get("/doc-types")
def get_doc_types():
    """Returns the list of valid project document types for the frontend dropdown."""
    return {"doc_types": VALID_DOC_TYPES}


@app.get("/projects/{pid}/files")
def list_project_files(pid: str, user: dict = Depends(get_current_user)):
    """
    Returns the folder/file tree for a project's upload directory.

    Response:
    {
      "project_name": "MultiTest",
      "folder_path": "/path/to/Uploaded Files/MultiTest",
      "tree": [
        {
          "folder": "Project Documents",
          "files": [
            {"name": "spec.pdf", "size": 1234567, "modified": "2026-05-21T04:45:34"},
            {"name": "protocol.xls", "size": 98765, "modified": "2026-05-21T04:45:34"}
          ]
        },
        {
          "folder": "Mails",
          "files": [
            {"name": "Email_RE-Budget.pdf", "size": 54321, "modified": "2026-05-21T04:45:34"}
          ]
        }
      ]
    }
    """
    require_project(pid, user["id"])

    # Get project name
    with db() as c:
        proj = c.execute("SELECT name FROM projects WHERE id=?", (pid,)).fetchone()
    if not proj:
        raise HTTPException(404, "Project not found")

    pname = proj["name"]
    safe_name = "".join(
        ch if ch.isalnum() or ch in " _-.()" else "_"
        for ch in pname
    ).strip() or pid[:8]

    project_root = UPLOAD_BASE_PATH / safe_name

    if not project_root.exists():
        # No uploaded files — return empty tree
        return {
            "project_name": pname,
            "folder_path": str(project_root),
            "tree": [],
        }

    tree = []
    try:
        # Also fetch doc_type/version and IDs from DB for project documents
        doc_metadata = {}  # filename -> {id, doc_type, version}
        email_metadata = {}  # subject/filename -> {id, subject}
        with db() as c:
            docs = c.execute(
                "SELECT id, filename, doc_type, version FROM project_documents WHERE project_id=?",
                (pid,)
            ).fetchall()
            for d in docs:
                doc_metadata[d["filename"]] = {
                    "id": d["id"],
                    "doc_type": d["doc_type"] or "",
                    "version": d["version"] or "v1",
                }

            # Get email IDs mapped by multiple keys for matching
            emails = c.execute(
                "SELECT id, subject, folder FROM emails WHERE project_id=?",
                (pid,)
            ).fetchall()
            # Build email lookup by multiple strategies
            email_by_subject = {}  # normalized subject -> {id, subject}
            email_list = []  # all emails for fuzzy matching
            for e in emails:
                subj = e["subject"] or ""
                eid = e["id"]
                email_by_subject[subj.lower().strip()] = {"id": eid, "subject": subj}
                email_list.append({"id": eid, "subject": subj})

            def _find_email_for_file(fname):
                """Try to match an Email_*.pdf filename to a DB email."""
                # Strip Email_ prefix and .pdf/.oxps extension
                base = fname
                for pfx in ("Email_", "email_"):
                    if base.startswith(pfx):
                        base = base[len(pfx):]
                        break
                for ext in (".pdf", ".oxps", ".PDF", ".OXPS"):
                    if base.endswith(ext):
                        base = base[:-len(ext)]
                        break

                # base is now the subject-like part, e.g. "RE- INES_Submission Feedback"
                # Try exact match first
                if base.lower().strip() in email_by_subject:
                    return email_by_subject[base.lower().strip()]

                # Try replacing "- " with ": " (filename → subject conversion)
                subj_guess = base.replace("- ", ": ").replace("-", ":").strip()
                if subj_guess.lower() in email_by_subject:
                    return email_by_subject[subj_guess.lower()]

                # Try with just "- " → ": "
                subj_guess2 = base.replace("- ", ": ").strip()
                if subj_guess2.lower() in email_by_subject:
                    return email_by_subject[subj_guess2.lower()]

                # Fuzzy: check if any DB subject is contained in the filename base
                base_lower = base.lower().strip()
                for em in email_list:
                    s = em["subject"].lower().strip()
                    # Normalize both for comparison
                    s_norm = s.replace(":", "").replace("-", "").replace("  ", " ").strip()
                    b_norm = base_lower.replace(":", "").replace("-", "").replace("  ", " ").strip()
                    if s_norm and b_norm and (s_norm == b_norm or s_norm in b_norm or b_norm in s_norm):
                        return em

                return None

            # Also build attachment lookup
            att_metadata = {}  # filename -> {id, email_id}
            atts = c.execute(
                "SELECT id, email_id, filename FROM attachment_contents WHERE project_id=?",
                (pid,)
            ).fetchall()
            for a in atts:
                att_metadata[a["filename"]] = {"id": a["id"], "email_id": a["email_id"]}

        # List top-level folders (Project Documents, Mails, etc.)
        for entry in sorted(project_root.iterdir()):
            if entry.is_dir():
                folder_info = {
                    "folder": entry.name,
                    "files": [],
                    "subfolders": [],  # For doc_type/version structure
                }
                # List files recursively within each folder
                for root, dirs, files in os.walk(entry):
                    rel_root = Path(root).relative_to(entry)
                    for fname in sorted(files):
                        fpath = Path(root) / fname
                        if fname.startswith(".") or fname.startswith("_upload_"):
                            continue
                        try:
                            stat = fpath.stat()
                            if str(rel_root) == ".":
                                display_path = fname
                            else:
                                display_path = str(rel_root / fname)

                            file_info = {
                                "name": display_path,
                                "filename": fname,
                                "size": stat.st_size,
                                "modified": datetime.fromtimestamp(
                                    stat.st_mtime
                                ).isoformat(),
                                "download_url": f"/projects/{pid}/download/{entry.name}/{display_path}",
                            }
                            # Add doc_type/version/id from DB metadata
                            if fname in doc_metadata:
                                file_info["id"] = doc_metadata[fname]["id"]
                                file_info["doc_type"] = doc_metadata[fname]["doc_type"]
                                file_info["version"] = doc_metadata[fname]["version"]
                                file_info["delete_type"] = "project_doc"

                            # Add email ID if this is an email file
                            elif fname.startswith("Email_") or fname.startswith("email_"):
                                match = _find_email_for_file(fname)
                                if match:
                                    file_info["id"] = match["id"]
                                    file_info["subject"] = match["subject"]
                                    file_info["delete_type"] = "email"

                            # Add attachment info if this is an attachment file
                            elif fname in att_metadata:
                                file_info["email_id"] = att_metadata[fname]["email_id"]
                                file_info["attachment_id"] = att_metadata[fname]["id"]
                                file_info["delete_type"] = "attachment"

                            folder_info["files"].append(file_info)
                        except Exception:
                            folder_info["files"].append({
                                "name": fname,
                                "filename": fname,
                                "size": 0,
                                "modified": "",
                            })

                # Build subfolder structure for Project Documents
                if entry.name == "Project Documents":
                    for sub in sorted(entry.iterdir()):
                        if sub.is_dir() and not sub.name.startswith("."):
                            sub_info = {"folder": sub.name, "versions": []}
                            for vsub in sorted(sub.iterdir()):
                                if vsub.is_dir() and not vsub.name.startswith("."):
                                    v_files = []
                                    for vf in sorted(vsub.iterdir()):
                                        if vf.is_file() and not vf.name.startswith("."):
                                            try:
                                                st = vf.stat()
                                                vf_info = {
                                                    "name": vf.name,
                                                    "size": st.st_size,
                                                    "modified": datetime.fromtimestamp(st.st_mtime).isoformat(),
                                                    "download_url": f"/projects/{pid}/download/Project Documents/{sub.name}/{vsub.name}/{vf.name}",
                                                }
                                                # Add DB ID for deletion
                                                if vf.name in doc_metadata:
                                                    vf_info["id"] = doc_metadata[vf.name]["id"]
                                                    vf_info["doc_type"] = doc_metadata[vf.name]["doc_type"]
                                                    vf_info["version"] = doc_metadata[vf.name]["version"]
                                                    vf_info["delete_type"] = "project_doc"
                                                v_files.append(vf_info)
                                            except Exception:
                                                v_files.append({"name": vf.name, "size": 0, "modified": ""})
                                    if v_files:
                                        sub_info["versions"].append({
                                            "version": vsub.name,
                                            "files": v_files,
                                        })
                            if sub_info["versions"]:
                                folder_info["subfolders"].append(sub_info)

                # Build subfolder structure for Mails (email folders)
                if entry.name == "Mails":
                    for sub in sorted(entry.iterdir()):
                        if sub.is_dir() and not sub.name.startswith("."):
                            mail_files = []
                            for mf in sorted(sub.iterdir()):
                                if mf.is_file() and not mf.name.startswith("."):
                                    try:
                                        st = mf.stat()
                                        mf_info = {
                                            "name": mf.name,
                                            "size": st.st_size,
                                            "modified": datetime.fromtimestamp(st.st_mtime).isoformat(),
                                            "download_url": f"/projects/{pid}/download/Mails/{sub.name}/{mf.name}",
                                        }
                                        # Add email ID
                                        if mf.name.startswith("Email_") or mf.name.startswith("email_"):
                                            match = _find_email_for_file(mf.name)
                                            if match:
                                                mf_info["id"] = match["id"]
                                                mf_info["subject"] = match["subject"]
                                                mf_info["delete_type"] = "email"
                                        if "delete_type" not in mf_info and mf.name in att_metadata:
                                            mf_info["email_id"] = att_metadata[mf.name]["email_id"]
                                            mf_info["attachment_id"] = att_metadata[mf.name]["id"]
                                            mf_info["delete_type"] = "attachment"
                                        mail_files.append(mf_info)
                                    except Exception:
                                        mail_files.append({"name": mf.name, "size": 0, "modified": ""})
                            # Also check for nested subfolders (attachments in subdirs)
                            for msub in sorted(sub.iterdir()):
                                if msub.is_dir() and not msub.name.startswith("."):
                                    for mf in sorted(msub.iterdir()):
                                        if mf.is_file() and not mf.name.startswith("."):
                                            try:
                                                st = mf.stat()
                                                mf_info = {
                                                    "name": f"{msub.name}/{mf.name}",
                                                    "size": st.st_size,
                                                    "modified": datetime.fromtimestamp(st.st_mtime).isoformat(),
                                                    "download_url": f"/projects/{pid}/download/Mails/{sub.name}/{msub.name}/{mf.name}",
                                                }
                                                if mf.name.startswith("Email_") or mf.name.startswith("email_"):
                                                    match = _find_email_for_file(mf.name)
                                                    if match:
                                                        mf_info["id"] = match["id"]
                                                        mf_info["subject"] = match["subject"]
                                                        mf_info["delete_type"] = "email"
                                                if "delete_type" not in mf_info and mf.name in att_metadata:
                                                    mf_info["email_id"] = att_metadata[mf.name]["email_id"]
                                                    mf_info["attachment_id"] = att_metadata[mf.name]["id"]
                                                    mf_info["delete_type"] = "attachment"
                                                mail_files.append(mf_info)
                                            except Exception:
                                                mail_files.append({"name": mf.name, "size": 0, "modified": ""})
                            folder_info["subfolders"].append({
                                "folder": sub.name,
                                "files": mail_files,
                            })

                tree.append(folder_info)

            elif entry.is_file() and not entry.name.startswith("."):
                # Files directly under project root (unusual but handle it)
                try:
                    stat = entry.stat()
                    # Put loose files under a "(root)" pseudo-folder
                    root_folder = next(
                        (t for t in tree if t["folder"] == "(root)"), None
                    )
                    if not root_folder:
                        root_folder = {"folder": "(root)", "files": []}
                        tree.append(root_folder)
                    root_folder["files"].append({
                        "name": entry.name,
                        "size": stat.st_size,
                        "modified": datetime.fromtimestamp(
                            stat.st_mtime
                        ).isoformat(),
                    })
                except Exception:
                    pass

    except Exception as e:
        raise HTTPException(500, f"Failed to list files: {e}")

    return {
        "project_name": pname,
        "folder_path": str(project_root),
        "tree": tree,
    }


@app.post("/projects/{pid}/add-files")
async def add_files_to_project(
    request: Request,
    bg: BackgroundTasks,
    pid: str,
    project_type: str = Form("", description="'Project Documents' or 'Mails'"),
    doc_type: str = Form("", description="Document type for Project Documents. Values: Specification, Scope, Protocol, Estimation, Work Order, Feedback, Report, Risk Register, MOM/Training, Best Practices, Other"),
    version: str = Form("v1", description="Version label for Project Documents. E.g. v1, v2, 1.0"),
    file: Optional[UploadFile] = File(None, description="Single file upload"),
    user: dict = Depends(get_current_user),
):
    """
    Add new files to an existing project with doc type and version support.

    For Mails: files go into Mails/<date_folder>/
    For Project Documents: files go into Project Documents/<doc_type>/<version>/

    Single file: project_type + doc_type + version + file
    Multi-file: files[] + types[] + doc_types[] + versions[] (paired arrays)
    """
    import base64, hashlib

    require_project(pid, user["id"])

    # Get project name
    with db() as c:
        proj = c.execute("SELECT name FROM projects WHERE id=?", (pid,)).fetchone()
    if not proj:
        raise HTTPException(404, "Project not found")

    pname = proj["name"]

    # ── Collect files and types from form ───────────────────────
    real_files = []
    type_strings = []

    if file and hasattr(file, 'filename') and file.filename:
        real_files.append(file)

    try:
        form = await request.form()
        for key in ("files", "file"):
            for v in form.getlist(key):
                if hasattr(v, 'filename') and v.filename:
                    already = any(
                        hasattr(r, 'filename') and r.filename == v.filename
                        for r in real_files
                    )
                    if not already:
                        real_files.append(v)
        raw_types = form.getlist("types")
        type_strings = [t for t in raw_types if isinstance(t, str) and t.strip()]

        # Fallback: project_type for all files
        if not type_strings:
            pt = project_type.strip() if isinstance(project_type, str) else ""
            if not pt:
                # Try from form as well
                pt_form = form.get("project_type", "")
                if isinstance(pt_form, str) and pt_form.strip():
                    pt = pt_form.strip()
            if pt:
                type_strings = [pt] * len(real_files)
    except Exception as e:
        print(f"  [AddFiles] Form read: {e}")

    if not real_files:
        raise HTTPException(400, "No files uploaded")

    # ── Assign types ────────────────────────────────────────────
    file_list = []
    valid_types = {"project documents", "project docs", "mails"}

    if type_strings and len(type_strings) == len(real_files):
        for f, t in zip(real_files, type_strings):
            if t.lower() not in valid_types:
                raise HTTPException(400, f"Invalid type: '{t}'")
            file_list.append((f, t.strip()))
    elif type_strings and len(type_strings) == 1:
        for f in real_files:
            file_list.append((f, type_strings[0]))
    else:
        raise HTTPException(400, "Provide 'types' for each file or 'project_type' for all")

    # ── Collect per-file doc_types and versions from form ───────
    doc_type_strings = []
    version_strings = []
    try:
        raw_doc_types = form.getlist("doc_types") if form else []
        doc_type_strings = [t for t in raw_doc_types if isinstance(t, str)]
        raw_versions = form.getlist("versions") if form else []
        version_strings = [v for v in raw_versions if isinstance(v, str)]
    except Exception:
        pass

    # Fallback to signature params for single-file mode
    if not doc_type_strings and doc_type.strip():
        doc_type_strings = [doc_type.strip()] * len(real_files)
    if not version_strings and version.strip():
        version_strings = [version.strip()] * len(real_files)

    # Pad to match file count (empty string = no type/version)
    while len(doc_type_strings) < len(file_list):
        doc_type_strings.append("")
    while len(version_strings) < len(file_list):
        version_strings.append("v1")

    # ── Create folders + extract files ──────────────────────────
    safe_name = "".join(
        ch if ch.isalnum() or ch in " _-.()" else "_"
        for ch in pname
    ).strip() or pid[:8]

    project_root = UPLOAD_BASE_PATH / safe_name
    total_extracted = 0
    file_results = []
    now = datetime.utcnow().isoformat()
    # Track doc_type/version per stored file for DB insertion
    stored_file_metadata = []  # [(filename, doc_type, version), ...]

    for idx, (upload_file, raw_type) in enumerate(file_list):
        type_folder = "Mails" if "mail" in raw_type.lower() else "Project Documents"
        file_doc_type = doc_type_strings[idx] if idx < len(doc_type_strings) else ""
        file_version = version_strings[idx] if idx < len(version_strings) else "v1"

        # Build the storage directory
        if type_folder == "Project Documents" and file_doc_type:
            # Project Documents/<DocType>/<Version>/
            safe_doc_type = "".join(
                ch if ch.isalnum() or ch in " _-.()" else "_"
                for ch in file_doc_type
            ).strip() or "Other"
            safe_version = "".join(
                ch if ch.isalnum() or ch in " _-.v()" else "_"
                for ch in file_version
            ).strip() or "v1"
            type_dir = project_root / type_folder / safe_doc_type / safe_version
        else:
            type_dir = project_root / type_folder

        try:
            type_dir.mkdir(parents=True, exist_ok=True)
        except Exception as e:
            file_results.append({"filename": upload_file.filename, "type": type_folder, "status": "error", "message": str(e)})
            continue

        file_bytes = await upload_file.read()
        fname = upload_file.filename or "unnamed"

        if not file_bytes:
            file_results.append({"filename": fname, "type": type_folder, "status": "error", "message": "Empty file"})
            continue

        if fname.lower().endswith(".zip"):
            tmp_zip = type_dir / f"_upload_{pid[:8]}_{fname}"
            try:
                tmp_zip.write_bytes(file_bytes)
                if not zipfile.is_zipfile(tmp_zip):
                    tmp_zip.unlink(missing_ok=True)
                    file_results.append({"filename": fname, "type": type_folder, "status": "error", "message": "Not a valid ZIP"})
                    continue

                with zipfile.ZipFile(tmp_zip, 'r') as zf:
                    for member in zf.namelist():
                        mp = Path(member)
                        if mp.is_absolute() or ".." in mp.parts:
                            tmp_zip.unlink(missing_ok=True)
                            raise HTTPException(400, f"ZIP has unsafe path: {member}")
                    zf.extractall(type_dir)
                    extracted = [n for n in zf.namelist() if not n.endswith("/")]
                    total_extracted += len(extracted)

                tmp_zip.unlink(missing_ok=True)

                # Flatten single-folder ZIPs
                subdirs = [d for d in type_dir.iterdir() if d.is_dir() and not d.name.startswith("_upload_")]
                files_in_root = [f for f in type_dir.iterdir() if f.is_file() and not f.name.startswith("_upload_")]
                if len(subdirs) == 1 and len(files_in_root) == 0:
                    nested_dir = subdirs[0]
                    print(f"  [AddFiles] Flattening: {nested_dir.name}/")
                    for item in list(nested_dir.iterdir()):
                        dest = type_dir / item.name
                        if not dest.exists():
                            item.rename(dest)
                    try:
                        nested_dir.rmdir()
                    except OSError:
                        pass

                # Recursive extraction: extract nested ZIPs (ZIP-of-ZIPs)
                nested_zips = [f for f in type_dir.iterdir()
                               if f.is_file() and f.suffix.lower() == ".zip"
                               and not f.name.startswith("_upload_")]
                if nested_zips:
                    nested_count = 0
                    for inner_zip in nested_zips:
                        try:
                            if not zipfile.is_zipfile(inner_zip):
                                continue
                            inner_name = inner_zip.stem
                            inner_dir = type_dir / inner_name
                            inner_dir.mkdir(parents=True, exist_ok=True)
                            with zipfile.ZipFile(inner_zip, 'r') as izf:
                                for member in izf.namelist():
                                    mp = Path(member)
                                    if mp.is_absolute() or ".." in mp.parts:
                                        continue
                                izf.extractall(inner_dir)
                                inner_files = [n for n in izf.namelist() if not n.endswith("/")]
                                total_extracted += len(inner_files)
                                nested_count += len(inner_files)
                            inner_zip.unlink(missing_ok=True)
                        except Exception as ie:
                            print(f"  [AddFiles] Inner ZIP '{inner_zip.name}': {ie}")
                    if nested_count:
                        print(f"  [AddFiles] Extracted {len(nested_zips)} nested ZIPs → {nested_count} file(s)")

                file_results.append({"filename": fname, "type": type_folder, "doc_type": file_doc_type, "version": file_version, "status": "extracted", "files_count": len(extracted)})
                # Track all extracted files for metadata
                for ef in extracted:
                    ef_name = Path(ef).name
                    stored_file_metadata.append((ef_name, file_doc_type, file_version))
                print(f"  [AddFiles] ZIP '{fname}' → {len(extracted)} file(s) into {type_folder}" +
                      (f"/{file_doc_type}/{file_version}" if file_doc_type else ""))

            except HTTPException:
                raise
            except Exception as e:
                tmp_zip.unlink(missing_ok=True)
                file_results.append({"filename": fname, "type": type_folder, "status": "error", "message": str(e)})
        else:
            # For Mails: create a date subfolder so scan_root can find it
            # scan_root expects: Mails/<DateFolder>/Email_xxx.pdf
            if type_folder == "Mails":
                date_folder_name = datetime.utcnow().strftime("%d%b%Y")
                mail_date_dir = type_dir / date_folder_name
                mail_date_dir.mkdir(parents=True, exist_ok=True)
                dest = mail_date_dir / fname
            else:
                dest = type_dir / fname
            try:
                dest.write_bytes(file_bytes)
                total_extracted += 1
                file_results.append({"filename": fname, "type": type_folder, "doc_type": file_doc_type, "version": file_version, "status": "stored"})
                stored_file_metadata.append((fname, file_doc_type, file_version))
            except Exception as e:
                file_results.append({"filename": fname, "type": type_folder, "status": "error", "message": str(e)})

    # ── Re-ingest (only new files will be stored, dedup handles rest) ──
    ingest_result = {}
    try:
        all_emails = []
        all_docs = []

        pdoc_dir = project_root / "Project Documents"
        if pdoc_dir.exists():
            print(f"  [ProjectDocs] Scanning bucket: Project Documents")
            _, scanned_docs = scan_root(str(project_root), include_attachment_bytes=True)
            all_docs.extend(scanned_docs)

        # ── Walk Project Documents recursively for doc_type/version files ──
        import base64 as _b64, hashlib as _hl
        recursive_doc_files = []
        if pdoc_dir.exists():
            for root_dir, _, fnames in os.walk(pdoc_dir):
                for fn in fnames:
                    if fn.startswith(".") or fn.startswith("_upload_"):
                        continue
                    fpath = Path(root_dir) / fn
                    if not fpath.is_file():
                        continue
                    rel = fpath.relative_to(pdoc_dir)
                    if len(rel.parts) <= 1:
                        continue
                    try:
                        raw = fpath.read_bytes()
                        sha = _hl.sha256(raw).hexdigest()
                        b64 = _b64.b64encode(raw).decode("ascii")
                        recursive_doc_files.append({
                            "filename": fn,
                            "rel_path": str(rel),
                            "file_size": len(raw),
                            "content_sha256": sha,
                            "data_b64": b64,
                        })
                    except Exception as e:
                        print(f"  [AddFiles] Read error {fn}: {e}")
        if recursive_doc_files:
            print(f"  [AddFiles] Recursive doc scan: {len(recursive_doc_files)} file(s) in subdirs")

        mails_dir = project_root / "Mails"
        if mails_dir.exists():
            scanned_emails, extra_docs = scan_root(str(mails_dir), include_attachment_bytes=True)
            all_emails.extend(scanned_emails)
            all_docs.extend(extra_docs)

        scanned = all_emails
        scanned_docs = all_docs

        emails_stored = 0
        attachments_stored = 0
        project_docs_stored = 0
        project_doc_images_stored = 0
        images_stored = 0
        skipped_dupes = 0

        def _to_recipient_dicts(items):
            out = []
            for s in items or []:
                s = (s or "").strip()
                if not s:
                    continue
                if "@" in s and " " not in s:
                    out.append({"name": "", "email": s.lower()})
                else:
                    out.append({"name": s, "email": ""})
            return out

        with db() as c:
            for e in scanned:
                scoped_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{pid}:{e.id}"))
                existing = c.execute("SELECT id FROM emails WHERE id=?", (scoped_id,)).fetchone()
                if existing:
                    skipped_dupes += 1
                    continue

                to_dicts = _to_recipient_dicts(e.recipients)
                cc_dicts = _to_recipient_dicts(e.cc)
                att_dicts = [{"name": a["filename"]} for a in e.attachments]

                c.execute("""
                    INSERT INTO emails
                    (id, project_id, message_id, conversation_id, subject,
                     sender_name, sender_email, date_time, folder,
                     to_list, cc_list, attachments,
                     attachment_names, attachment_count,
                     body_text, extraction_status, added_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'pending',?)
                """, (
                    scoped_id, pid, "", "", e.subject, e.sender_name, e.sender_email,
                    e.date_time, "filesystem",
                    json.dumps(to_dicts), json.dumps(cc_dicts), json.dumps(att_dicts),
                    json.dumps([a["filename"] for a in e.attachments]),
                    len(e.attachments), e.body, now,
                ))
                emails_stored += 1

                for a in e.attachments:
                    att_id = str(uuid.uuid4())
                    c.execute("""
                        INSERT INTO attachment_contents
                        (id, project_id, email_id, filename, file_size,
                         data_b64, content_sha256, extraction_status, added_at)
                        VALUES (?,?,?,?,?,?,?,'pending',?)
                    """, (att_id, pid, scoped_id, a["filename"], a["size"],
                          a["data_b64"], a["content_sha256"], now))
                    attachments_stored += 1

                for img in (e.images or []):
                    img_id = str(uuid.uuid4())
                    c.execute("""
                        INSERT INTO email_images
                        (id, project_id, email_id, sha256, page_num,
                         image_index, width, height, caption, context,
                         png_b64, extraction_status, added_at)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,'pending',?)
                    """, (img_id, pid, scoped_id, img["sha256"],
                          img.get("page_num", 0), img.get("image_index", 0),
                          img.get("width", 0), img.get("height", 0),
                          img.get("caption", ""), img.get("context", ""),
                          img["png_b64"], now))
                    images_stored += 1

            for d in scanned_docs:
                scoped_doc_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{pid}:{d.id}"))
                existing_doc = c.execute("SELECT id FROM project_documents WHERE id=?", (scoped_doc_id,)).fetchone()
                if existing_doc:
                    skipped_dupes += 1
                    continue

                # Look up doc_type and version from stored metadata
                file_meta_doc_type = ""
                file_meta_version = "v1"
                for sfn, sdt, sv in stored_file_metadata:
                    if sfn == d.filename:
                        file_meta_doc_type = sdt
                        file_meta_version = sv
                        break

                c.execute("""
                    INSERT INTO project_documents
                    (id, project_id, filename, doc_type, version,
                     file_size, data_b64,
                     content_sha256, extraction_status, added_at)
                    VALUES (?,?,?,?,?,?,?,?,'pending',?)
                """, (scoped_doc_id, pid, d.filename,
                      file_meta_doc_type, file_meta_version,
                      d.file_size, d.data_b64, d.content_sha256, now))
                project_docs_stored += 1

                for img in (d.images or []):
                    pdimg_natural_id = f"{scoped_doc_id}:{img['sha256']}:{img['page_num']}:{img['image_index']}"
                    pdimg_id = str(uuid.uuid5(uuid.NAMESPACE_URL, pdimg_natural_id))
                    existing_img = c.execute("SELECT id FROM project_doc_images WHERE id=?", (pdimg_id,)).fetchone()
                    if existing_img:
                        continue
                    c.execute("""
                        INSERT INTO project_doc_images
                        (id, project_id, project_doc_id, page_num, image_index,
                         sha256, width, height, caption, context, png_b64,
                         extraction_status, added_at)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,'pending',?)
                    """, (pdimg_id, pid, scoped_doc_id, img["page_num"],
                          img["image_index"], img["sha256"],
                          img.get("width", 0), img.get("height", 0),
                          img.get("caption", ""), img.get("context", ""),
                          img.get("png_b64", ""), now))
                    project_doc_images_stored += 1

            # ── Recursive project doc files (from subdirectories) ──
            for rdf in recursive_doc_files:
                natural_id = f"{pid}:pdoc:{rdf['content_sha256']}:{rdf['rel_path']}"
                scoped_doc_id = str(uuid.uuid5(uuid.NAMESPACE_URL, natural_id))
                existing_doc = c.execute(
                    "SELECT id FROM project_documents WHERE id=?",
                    (scoped_doc_id,)
                ).fetchone()
                if existing_doc:
                    skipped_dupes += 1
                    continue

                file_meta_doc_type = ""
                file_meta_version = "v1"
                for sfn, sdt, sv in stored_file_metadata:
                    if sfn == rdf["filename"]:
                        file_meta_doc_type = sdt
                        file_meta_version = sv
                        break

                c.execute("""
                    INSERT INTO project_documents
                    (id, project_id, filename, doc_type, version,
                     file_size, data_b64,
                     content_sha256, extraction_status, added_at)
                    VALUES (?,?,?,?,?,?,?,?,'pending',?)
                """, (
                    scoped_doc_id, pid, rdf["filename"],
                    file_meta_doc_type, file_meta_version,
                    rdf["file_size"], rdf["data_b64"],
                    rdf["content_sha256"], now,
                ))
                project_docs_stored += 1

        ingest_result = {
            "emails_stored": emails_stored,
            "attachments_stored": attachments_stored,
            "project_docs_stored": project_docs_stored,
            "project_doc_images_stored": project_doc_images_stored,
            "images_stored": images_stored,
            "skipped_duplicates": skipped_dupes,
        }
        print(f"  [AddFiles] Ingest: {ingest_result}")

    except Exception as e:
        print(f"  [AddFiles] Ingest error: {e}")
        import traceback; traceback.print_exc()
        ingest_result = {"error": str(e)}

    # ── Auto re-generate (incremental) ──────────────────────────
    new_items = (ingest_result.get("emails_stored", 0) +
                 ingest_result.get("project_docs_stored", 0))
    if new_items > 0:
        def _auto_regen():
            try:
                token = request.headers.get("authorization", "")
                r = http.post(
                    f"http://localhost:8000/projects/{pid}/generate",
                    headers={"Authorization": token},
                    timeout=10,
                )
                if r.ok:
                    print(f"  [AddFiles] Incremental generation started for {pid[:8]}")
                else:
                    print(f"  [AddFiles] Generate trigger: {r.status_code}")
            except Exception as e:
                print(f"  [AddFiles] Auto-generate error: {e}")

        bg.add_task(_auto_regen)
        gen_message = "Incremental KG generation started — only new items will be processed."
    else:
        gen_message = "All files were duplicates — no generation needed."

    return {
        "project_id": pid,
        "project_name": pname,
        "files": file_results,
        "total_extracted": total_extracted,
        "ingest": ingest_result,
        "status": "added_and_regenerating" if new_items > 0 else "no_new_items",
        "message": f"{total_extracted} file(s) added to '{pname}'. {gen_message}",
    }


@app.post("/projects/{pid}/generate")
def generate(pid: str, user: dict = Depends(get_current_user)):
    require_project(pid, user["id"])

    lock = get_project_lock(pid)
    if not lock.acquire(blocking=False):
        raise HTTPException(409, "Generation already in progress for this project")

    set_status(pid, "extracting")

    def run():
        t_start = time.time()
        try:
            print(f"  [Generate] ═══ Starting worker for {pid[:8]} ═══")
            with db() as c:
                rows = c.execute(
                    "SELECT * FROM emails WHERE project_id=? "
                    "AND (extraction_status = 'pending' "
                    "     OR extraction_status IS NULL)",
                    (pid,)
                ).fetchall()
            emails = [dict(r) for r in rows]

            # Count already-processed emails for context
            with db() as c:
                done_count = c.execute(
                    "SELECT COUNT(*) as n FROM emails "
                    "WHERE project_id=? AND extraction_status='done'",
                    (pid,)
                ).fetchone()["n"]

            if done_count > 0:
                print(f"  [Generate] Phase 1: {done_count} emails already processed, "
                      f"{len(emails)} new/pending emails to process")
            else:
                print(f"  [Generate] Phase 1: build_graph on {len(emails)} emails")

            kg.build_graph(pid, emails,
                           status_callback=lambda s: set_status(pid, s))

            # Mark processed emails as 'done' so they're skipped on re-run
            if emails and not kg.is_cancelled(pid):
                with db() as c:
                    for email in emails:
                        try:
                            c.execute(
                                "UPDATE emails SET extraction_status='done' "
                                "WHERE id=?", (email["id"],)
                            )
                        except Exception as e:
                            print(f"  [Generate] Email status update failed: {e}")
                print(f"  [Generate] Marked {len(emails)} email(s) as done")

            # Check for cancellation (project deleted) before moving on
            if kg.is_cancelled(pid):
                print(f"  [Generate] Cancelled mid-run for {pid[:8]} — stopping")
                return

            print(f"  [Generate] Phase 1 done in {time.time()-t_start:.1f}s. "
                  f"Phase 2: fetching pending attachments")
            set_status(pid, "extracting_attachments")
            with db() as c:
                att_rows = c.execute("""
                    SELECT ac.*, e.subject, e.sender_name, e.sender_email,
                           e.date_time
                    FROM attachment_contents ac
                    LEFT JOIN emails e ON e.id = ac.email_id
                    WHERE ac.project_id = ?
                      AND (ac.data_b64 IS NOT NULL AND ac.data_b64 != ''
                           OR ac.blob_path IS NOT NULL AND ac.blob_path != '')
                      AND ac.extraction_status = 'pending'
                """, (pid,)).fetchall()
            attachments = [dict(r) for r in att_rows]

            # If FS storage: read bytes and add data_b64 back in-memory
            if STORE_BLOBS_ON_FS:
                import base64 as _b64
                for att in attachments:
                    if not att.get("data_b64") and att.get("blob_path"):
                        try:
                            raw = Path(att["blob_path"]).read_bytes()
                            att["data_b64"] = _b64.b64encode(raw).decode()
                        except Exception as e:
                            print(f"  [Generate] Blob read failed: {e}")

            if attachments and not kg.is_cancelled(pid):
                print(f"  [Generate] Phase 2: build_attachment_graph on "
                      f"{len(attachments)} attachment(s)")
                t_att = time.time()
                results = kg.build_attachment_graph(
                    pid, attachments,
                    status_callback=lambda s: set_status(pid, s)
                )
                print(f"  [Generate] Phase 2 done in {time.time()-t_att:.1f}s. "
                      f"Writing extraction status to SQLite...")

                if not kg.is_cancelled(pid):
                    # Individual commits per row — avoids holding a long write
                    # transaction (which could block status-callback writes
                    # under WAL contention), and gives visible progress.
                    t_upd = time.time()
                    written = 0
                    for att in attachments:
                        if kg.is_cancelled(pid):
                            print(f"  [Generate] Cancelled during SQL updates")
                            break
                        extracted = (results or {}).get(att["id"], "")
                        try:
                            with db() as c:
                                c.execute(
                                    "UPDATE attachment_contents "
                                    "SET extraction_status='done', extracted_text=? "
                                    "WHERE id=?",
                                    (extracted, att["id"])
                                )
                            written += 1
                        except Exception as sql_err:
                            print(f"  [Generate] SQL update failed for "
                                  f"{att.get('filename','?')}: {sql_err}")
                    print(f"  [Generate] Wrote {written}/{len(attachments)} "
                          f"attachment rows in {time.time()-t_upd:.1f}s")

            if kg.is_cancelled(pid):
                print(f"  [Generate] Cancelled — not marking done")
                return

            # ── Phase 2.5: project documents (project-level reference docs) ─
            # Pull pending project documents and run them through the same
            # extraction pipeline as attachments, but tag them as project
            # docs in Neo4j and LanceDB so retrieval can distinguish them.
            with db() as c:
                pdoc_rows = c.execute("""
                    SELECT id, filename, file_size, data_b64,
                           content_sha256
                    FROM project_documents
                    WHERE project_id = ?
                      AND extraction_status = 'pending'
                """, (pid,)).fetchall()
            project_docs = [dict(r) for r in pdoc_rows]

            if project_docs and not kg.is_cancelled(pid):
                print(f"  [Generate] Phase 2.5: build_project_docs_graph on "
                      f"{len(project_docs)} project document(s)")
                t_pdoc = time.time()
                pdoc_results = kg.build_project_docs_graph(
                    pid, project_docs,
                    status_callback=lambda s: set_status(pid, s),
                )
                print(f"  [Generate] Phase 2.5 done in "
                      f"{time.time()-t_pdoc:.1f}s")

                if not kg.is_cancelled(pid):
                    written = 0
                    for d in project_docs:
                        if kg.is_cancelled(pid):
                            break
                        # pdoc_results is {doc_id: extracted_text}
                        extracted = (pdoc_results or {}).get(d["id"], "")
                        try:
                            with db() as c:
                                c.execute(
                                    "UPDATE project_documents "
                                    "SET extraction_status='done', "
                                    "    extracted_text=? "
                                    "WHERE id=?",
                                    (extracted, d["id"])
                                )
                            written += 1
                        except Exception as sql_err:
                            print(f"  [Generate] PDoc SQL update failed "
                                  f"for {d['filename']}: {sql_err}")
                    print(f"  [Generate] Wrote {written}/{len(project_docs)} "
                          f"project doc rows")

            if kg.is_cancelled(pid):
                print(f"  [Generate] Cancelled — not marking done")
                return

            # ── Phase 2.6: project doc images (VLM analysis) ────────────────
            # Pull every pending project-doc image, joined with its parent
            # doc's filename so the VLM has document context (analogous to
            # how Phase 3 joins emails). Same VLM pipeline as Phase 3 —
            # qwen2.5vl produces a structured description, the chunk gets
            # embedded into LanceDB with its own modality.
            with db() as c:
                pdimg_rows = c.execute("""
                    SELECT pdi.*, pd.filename as doc_filename
                    FROM project_doc_images pdi
                    LEFT JOIN project_documents pd ON pd.id = pdi.project_doc_id
                    WHERE pdi.project_id = ?
                      AND pdi.extraction_status = 'pending'
                """, (pid,)).fetchall()
            project_doc_images = [dict(r) for r in pdimg_rows]

            if project_doc_images and not kg.is_cancelled(pid):
                print(f"  [Generate] Phase 2.6: build_project_doc_images_graph "
                      f"on {len(project_doc_images)} image(s)")
                t_pdimg = time.time()
                pdimg_results = kg.build_project_doc_images_graph(
                    pid, project_doc_images,
                    status_callback=lambda s: set_status(pid, s),
                )
                print(f"  [Generate] Phase 2.6 done in "
                      f"{time.time()-t_pdimg:.1f}s")

                if not kg.is_cancelled(pid):
                    written = 0
                    for img in project_doc_images:
                        if kg.is_cancelled(pid):
                            break
                        desc = (pdimg_results or {}).get(img["id"], "")
                        try:
                            with db() as c:
                                c.execute(
                                    "UPDATE project_doc_images "
                                    "SET extraction_status='done', "
                                    "    description=? "
                                    "WHERE id=?",
                                    (desc, img["id"])
                                )
                            written += 1
                        except Exception as sql_err:
                            print(f"  [Generate] PDoc image SQL update failed "
                                  f"for image {img['id']}: {sql_err}")
                    print(f"  [Generate] Wrote {written}/{len(project_doc_images)} "
                          f"project doc image rows")

            if kg.is_cancelled(pid):
                print(f"  [Generate] Cancelled — not marking done")
                return

            # ── Phase 3: inline images (PDF emails only) ───────────────
            # Pull every pending image for this project, joined with its
            # parent email's metadata so the VLM call has subject/sender
            # context to anchor the description.
            with db() as c:
                img_rows = c.execute("""
                    SELECT ei.*, e.subject, e.sender_name, e.sender_email,
                           e.date_time
                    FROM email_images ei
                    LEFT JOIN emails e ON e.id = ei.email_id
                    WHERE ei.project_id = ?
                      AND ei.extraction_status = 'pending'
                """, (pid,)).fetchall()
            images = [dict(r) for r in img_rows]

            if images and not kg.is_cancelled(pid):
                print(f"  [Generate] Phase 3: build_image_graph on "
                      f"{len(images)} image(s)")
                t_img = time.time()
                img_results = kg.build_image_graph(
                    pid, images,
                    status_callback=lambda s: set_status(pid, s)
                )
                print(f"  [Generate] Phase 3 done in {time.time()-t_img:.1f}s")

                # Write descriptions back to SQLite + mark done
                if not kg.is_cancelled(pid):
                    written = 0
                    for img in images:
                        if kg.is_cancelled(pid):
                            print(f"  [Generate] Cancelled during image SQL updates")
                            break
                        desc = (img_results or {}).get(img["id"], "")
                        try:
                            with db() as c:
                                c.execute(
                                    "UPDATE email_images "
                                    "SET extraction_status='done', description=? "
                                    "WHERE id=?",
                                    (desc, img["id"])
                                )
                            written += 1
                        except Exception as sql_err:
                            print(f"  [Generate] Image SQL update failed for "
                                  f"{img['id'][:8]}: {sql_err}")
                    print(f"  [Generate] Wrote {written}/{len(images)} image rows")

            if kg.is_cancelled(pid):
                print(f"  [Generate] Cancelled mid-image-phase")
                return

            # ── Auto-link: create cross-references, thread links, person merges ──
            if kg.enhancements:
                try:
                    link_result = kg.enhancements.post_ingestion_link(pid)
                    print(f"  [Generate] Auto-linked: {link_result}")
                except Exception as link_err:
                    print(f"  [Generate] Auto-link error: {link_err}")

            set_status(pid, "done")
            print(f"  [Generate] ═══ DONE in {time.time()-t_start:.1f}s ═══")
        except Exception as e:
            import traceback; traceback.print_exc()
            print(f"  [Generate] Error: {e}")
            # Don't write error status to a deleted project
            if not kg.is_cancelled(pid):
                set_error(pid, str(e))
        finally:
            lock.release()
            print(f"  [Generate] Lock released for {pid[:8]}")

    threading.Thread(target=run, daemon=True).start()
    return {"message": "started"}


@app.get("/projects/{pid}/status")
def status(pid: str, user: dict = Depends(get_current_user)):
    """
    Returns:
      status:   the raw status string — backward-compatible with existing frontends
      phase:    stable phase name (e.g. "extracting") without the "N/M" suffix
      progress: {current: N, total: M} when available, else null
      error:    error message if gen_status == "error"
    """
    require_project(pid, user["id"])
    with db() as c:
        row = c.execute(
            "SELECT gen_status, gen_error FROM projects WHERE id=?", (pid,)
        ).fetchone()
    if not row:
        raise HTTPException(404)

    raw = row["gen_status"] or "idle"
    phase = raw
    progress = None

    # Progress-bearing statuses look like "extracting 3/14"
    import re as _re
    m = _re.match(r"^(\S+)\s+(\d+)\s*/\s*(\d+)$", raw)
    if m:
        phase    = m.group(1)
        progress = {"current": int(m.group(2)), "total": int(m.group(3))}

    return {
        "status":   raw,            # old contract preserved
        "phase":    phase,          # stable name for frontends that want it
        "progress": progress,       # {current, total} or null
        "error":    row["gen_error"],
    }


@app.get("/projects/{pid}/graph")
def graph(pid: str, user: dict = Depends(get_current_user)):
    require_project(pid, user["id"])
    return kg.get_graph_data(pid)


@app.get("/projects/{pid}/stats")
def project_stats(pid: str, user: dict = Depends(get_current_user)):
    """
    Fast stat chips for the frontend. Returns counts without loading the
    whole graph. Works even if KG generation hasn't run yet (counts
    ingested emails and attachment blobs from SQLite).
    """
    require_project(pid, user["id"])
    stats = {
        "emails": 0, "people": 0, "decisions": 0,
        "queries": 0, "actions": 0, "attachments": 0,
    }

    # SQLite side — always available (ingested before KG is built)
    with db() as c:
        row = c.execute(
            "SELECT COUNT(*) FROM emails WHERE project_id=?", (pid,)
        ).fetchone()
        stats["emails"] = int(row[0]) if row else 0

        row = c.execute(
            "SELECT COUNT(*) FROM attachment_contents WHERE project_id=?",
            (pid,)
        ).fetchone()
        stats["attachments"] = int(row[0]) if row else 0

    # Neo4j side — populated only after KG generation. Swallow errors
    # so stats still return usefully when Neo4j is down or empty.
    try:
        with kg.driver.session() as s:
            row = s.run("""
                MATCH (:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                OPTIONAL MATCH (p:Person {project_id:$pid})
                OPTIONAL MATCH (d:Decision {project_id:$pid})
                OPTIONAL MATCH (q:Query {project_id:$pid})
                OPTIONAL MATCH (a:ActionItem {project_id:$pid})
                RETURN count(DISTINCT p) AS people,
                       count(DISTINCT d) AS decisions,
                       count(DISTINCT q) AS queries,
                       count(DISTINCT a) AS actions
            """, pid=pid).single()
            if row:
                stats["people"]    = int(row["people"] or 0)
                stats["decisions"] = int(row["decisions"] or 0)
                stats["queries"]   = int(row["queries"] or 0)
                stats["actions"]   = int(row["actions"] or 0)
    except Exception as e:
        print(f"  [Stats] Neo4j count error (non-fatal): {e}")

    return stats


class DownloadRequest(BaseModel):
    filepath: str


@app.post("/projects/{pid}/download",
          response_class=Response)
def download_project_file(pid: str, body: DownloadRequest,
                          user: dict = Depends(get_current_user)):
    """
    Serve any file from the project's upload directory.
    Send filepath in the JSON body:
      {"filepath": "Mails/DCIL Colaboration_05Mar2026/Email_DCIL Colaboration.pdf"}
      {"filepath": "Project Documents/Feedback/V1/A3_Client_Comment.docx"}
    """
    import mimetypes

    require_project(pid, user["id"])
    filepath = body.filepath

    # Get project name to find folder
    with db() as c:
        proj = c.execute("SELECT name FROM projects WHERE id=?", (pid,)).fetchone()
    if not proj:
        raise HTTPException(404, "Project not found")

    safe_name = "".join(
        ch if ch.isalnum() or ch in " _-.()" else "_"
        for ch in (proj["name"] or "")
    ).strip()

    project_root = UPLOAD_BASE_PATH / safe_name
    target = project_root / filepath

    # Security: ensure the path doesn't escape project root
    try:
        target.resolve().relative_to(project_root.resolve())
    except ValueError:
        raise HTTPException(403, "Access denied — path outside project directory")

    if not target.is_file():
        raise HTTPException(404, f"File not found: {filepath}")

    # Read and serve
    raw = target.read_bytes()
    content_type, _ = mimetypes.guess_type(target.name)
    if not content_type:
        content_type = "application/octet-stream"

    return Response(
        content=raw,
        media_type=content_type,
        headers={
            "Content-Disposition": f'inline; filename="{target.name}"',
            "Content-Length": str(len(raw)),
        },
    )


@app.get("/projects/{pid}/email/{eid}/attachment/{filename:path}",
         response_class=Response)
def get_attachment_file(pid: str, eid: str, filename: str,
                        user: dict = Depends(get_current_user)):
    """Serve attachment — handles both FS blobs and SQLite base64."""
    import mimetypes
    from fastapi.responses import Response
    require_project(pid, user["id"])

    row = None
    with db() as c:
        row = c.execute("""
            SELECT data_b64, blob_path, filename FROM attachment_contents
            WHERE email_id = ? AND project_id = ?
              AND (filename = ? OR filename LIKE ?)
            LIMIT 1
        """, (eid, pid, filename, f"%{filename}%")).fetchone()

        if not row or not (row["data_b64"] or row["blob_path"]):
            row = c.execute("""
                SELECT data_b64, blob_path, filename FROM attachment_contents
                WHERE project_id = ?
                  AND (filename = ? OR filename LIKE ?)
                  AND ((data_b64 IS NOT NULL AND data_b64 != '')
                       OR (blob_path IS NOT NULL AND blob_path != ''))
                LIMIT 1
            """, (pid, filename, f"%{filename}%")).fetchone()

        if not row or not (row["data_b64"] or row["blob_path"]):
            stem = filename.rsplit(".", 1)[0] if "." in filename else filename
            if len(stem) > 3:
                row = c.execute("""
                    SELECT data_b64, blob_path, filename FROM attachment_contents
                    WHERE project_id = ?
                      AND filename LIKE ?
                      AND ((data_b64 IS NOT NULL AND data_b64 != '')
                           OR (blob_path IS NOT NULL AND blob_path != ''))
                    LIMIT 1
                """, (pid, f"%{stem}%")).fetchone()

    if not row:
        raise HTTPException(
            404,
            detail=f"Attachment '{filename}' not stored. "
                   f"Re-add this email to the project to store its attachments."
        )

    file_bytes = read_attachment_bytes(dict(row))
    if not file_bytes:
        raise HTTPException(500, "Failed to load attachment bytes")

    mime, _ = mimetypes.guess_type(row["filename"])
    if not mime:
        mime = "application/octet-stream"
    return Response(
        content=file_bytes,
        media_type=mime,
        headers={"Content-Disposition": f'inline; filename="{row["filename"]}"'}
    )


@app.get("/projects/{pid}/image/{img_id}",
         response_class=Response)
def get_image_bytes(pid: str, img_id: str,
                    user: dict = Depends(get_current_user)):
    """
    Serve a single inline image extracted from a PDF email. The chat UI
    uses this to render thumbnails and the full-size view in source cards.

    Returns the raw PNG bytes with image/png content-type. Authenticated;
    tied to project ownership so users can't enumerate other projects'
    images by guessing UUIDs.
    """
    import base64 as _b64
    from fastapi.responses import Response
    require_project(pid, user["id"])

    with db() as c:
        row = c.execute("""
            SELECT png_b64 FROM email_images
            WHERE id = ? AND project_id = ?
        """, (img_id, pid)).fetchone()
    if not row or not row["png_b64"]:
        raise HTTPException(404, "Image not found")

    try:
        png_bytes = _b64.b64decode(row["png_b64"])
    except Exception:
        raise HTTPException(500, "Image data corrupt")

    return Response(
        content=png_bytes,
        media_type="image/png",
        headers={
            # Cache aggressively — image bytes never change once stored
            "Cache-Control": "private, max-age=86400",
        },
    )


@app.get("/projects/{pid}/project-doc/{doc_id}",
         response_class=Response)
def get_project_doc_bytes(pid: str, doc_id: str,
                          user: dict = Depends(get_current_user)):
    """
    Serve a single project document's bytes for download. Project
    documents are reference materials (specs, work orders, format
    guides) that exist independently of any email. The chat UI surfaces
    them as their own source-kind in citations and offers a download
    button on the source card — this route serves the bytes for that
    download.

    Returns the raw bytes with a content-type guessed from the filename
    extension. Authenticated; tied to project ownership.
    """
    import base64 as _b64
    import mimetypes as _mt
    from fastapi.responses import Response
    require_project(pid, user["id"])

    with db() as c:
        row = c.execute("""
            SELECT filename, data_b64 FROM project_documents
            WHERE id = ? AND project_id = ?
        """, (doc_id, pid)).fetchone()
    if not row or not row["data_b64"]:
        raise HTTPException(404, "Project document not found")

    try:
        file_bytes = _b64.b64decode(row["data_b64"])
    except Exception:
        raise HTTPException(500, "Project document data corrupt")

    mime, _ = _mt.guess_type(row["filename"])
    if not mime:
        mime = "application/octet-stream"
    return Response(
        content=file_bytes,
        media_type=mime,
        headers={
            "Content-Disposition": f'inline; filename="{row["filename"]}"',
            "Cache-Control": "private, max-age=86400",
        },
    )


@app.get("/projects/{pid}/project-doc-image/{img_id}",
         response_class=Response)
def get_project_doc_image_bytes(pid: str, img_id: str,
                                user: dict = Depends(get_current_user)):
    """
    Serve a single project-doc image's PNG bytes for inline rendering
    in the chat UI. Mirrors /projects/{pid}/image/{img_id} but pulls
    from the project_doc_images table.
    """
    import base64 as _b64
    from fastapi.responses import Response
    require_project(pid, user["id"])

    with db() as c:
        row = c.execute("""
            SELECT png_b64 FROM project_doc_images
            WHERE id = ? AND project_id = ?
        """, (img_id, pid)).fetchone()
    if not row or not row["png_b64"]:
        raise HTTPException(404, "Project doc image not found")

    try:
        png_bytes = _b64.b64decode(row["png_b64"])
    except Exception:
        raise HTTPException(500, "Image data corrupt")

    return Response(
        content=png_bytes,
        media_type="image/png",
        headers={"Cache-Control": "private, max-age=86400"},
    )


@app.get("/projects/{pid}/emails")
def list_project_emails(pid: str, user: dict = Depends(get_current_user)):
    require_project(pid, user["id"])
    with db() as c:
        rows = c.execute("""
            SELECT id, subject, sender_name, sender_email,
                   date_time, folder, attachment_count, attachment_names,
                   body_text
            FROM emails
            WHERE project_id = ?
            ORDER BY date_time DESC
        """, (pid,)).fetchall()
    emails = []
    for r in rows:
        row = dict(r)
        try:
            row["attachment_names"] = json.loads(row["attachment_names"] or "[]")
        except:
            row["attachment_names"] = []
        row["body_preview"] = (row.get("body_text") or "")[:200]
        del row["body_text"]
        emails.append(row)
    return {"emails": emails, "total": len(emails)}


@app.get("/projects/{pid}/owner")
def get_project_owner(pid: str, user: dict = Depends(get_current_user)):
    with db() as c:
        row = c.execute("""
            SELECT u.username, u.email
            FROM projects p
            LEFT JOIN users u ON u.id = p.user_id
            WHERE p.id = ?
        """, (pid,)).fetchone()
    if not row:
        raise HTTPException(404, "Project not found")
    return {
        "owner_username": row["username"],
        "owner_email":    row["email"],
    }


@app.get("/projects/{pid}/email/{eid}")
def get_email_detail(pid: str, eid: str, user: dict = Depends(get_current_user)):
    require_project(pid, user["id"])
    with db() as c:
        row = c.execute("""
            SELECT id, subject, sender_name, sender_email, date_time,
                   body_text, to_list, cc_list, attachment_names,
                   attachment_count, folder, message_id
            FROM emails WHERE id=? AND project_id=?
        """, (eid, pid)).fetchone()
    if not row:
        raise HTTPException(404, "Email not found")
    r = dict(row)
    try: r["to_list"] = json.loads(r["to_list"] or "[]")
    except: r["to_list"] = []
    try: r["cc_list"] = json.loads(r["cc_list"] or "[]")
    except: r["cc_list"] = []
    try: r["attachment_names"] = json.loads(r["attachment_names"] or "[]")
    except: r["attachment_names"] = []
    return r


@app.post("/projects/{pid}/chat")
def chat(pid: str, body: ChatIn, user: dict = Depends(get_current_user)):
    require_project(pid, user["id"])
    result = kg.chat_query(pid, body.question, history=body.history or [])
    _hydrate_source_bodies(result, pid)
    return result


# ══════════════════════════════════════════════════════════════════════════════
#  GRAPH ENHANCEMENT ENDPOINTS
# ══════════════════════════════════════════════════════════════════════════════

@app.get("/projects/{pid}/timeline")
def get_timeline(pid: str, start_date: str = None, end_date: str = None,
                 user: dict = Depends(get_current_user)):
    """Get chronological project timeline of all events."""
    require_project(pid, user["id"])
    if not kg.enhancements:
        raise HTTPException(501, "Graph enhancements not loaded")
    return {"timeline": kg.enhancements.get_timeline(pid, start_date, end_date)}


@app.get("/projects/{pid}/topics")
def get_topics(pid: str, user: dict = Depends(get_current_user)):
    """Get topic clusters detected from email communication patterns."""
    require_project(pid, user["id"])
    if not kg.enhancements:
        raise HTTPException(501, "Graph enhancements not loaded")
    return {"topics": kg.enhancements.get_topics(pid)}


@app.get("/projects/{pid}/contradictions")
def get_contradictions(pid: str, user: dict = Depends(get_current_user)):
    """Detect potential contradictions between decisions across emails."""
    require_project(pid, user["id"])
    if not kg.enhancements:
        raise HTTPException(501, "Graph enhancements not loaded")
    return {"contradictions": kg.enhancements.get_contradictions(pid)}


@app.get("/projects/{pid}/graph")
def get_graph_data(pid: str, max_nodes: int = 100,
                   user: dict = Depends(get_current_user)):
    """Get graph nodes and edges for visual exploration."""
    require_project(pid, user["id"])
    if not kg.enhancements:
        raise HTTPException(501, "Graph enhancements not loaded")
    return kg.enhancements.get_graph_data(pid, max_nodes)


@app.get("/projects/{pid}/person/{name}")
def get_person_profile(pid: str, name: str,
                       user: dict = Depends(get_current_user)):
    """Get comprehensive profile for a person across all project communications."""
    require_project(pid, user["id"])
    if not kg.enhancements:
        raise HTTPException(501, "Graph enhancements not loaded")
    return kg.enhancements.get_person_profile(pid, name)


@app.post("/projects/{pid}/relink")
def relink_project(pid: str, user: dict = Depends(get_current_user)):
    """Manually trigger auto-linking (cross-references, threads, person merges)."""
    require_project(pid, user["id"])
    if not kg.enhancements:
        raise HTTPException(501, "Graph enhancements not loaded")
    result = kg.enhancements.post_ingestion_link(pid)
    return {"ok": True, **result}


def _hydrate_source_bodies(result: dict, pid: str) -> None:
    """
    graph_builder returns sources of two kinds:
      kind="email"      → has an `id` pointing at the Email row in SQLite
      kind="attachment" → has `email_id` + `filename` pointing at attachment_contents

    For email sources we replace `body_preview` (which is the LLM-generated
    `key_info` summary) with the real body from SQLite, and add `body_full`
    so the UI can show the unabridged email when expanded.

    Attachment sources don't need hydration here — the chat layer already
    fetched DocumentContent metadata (summary, text_preview) from Neo4j,
    and the bytes themselves are served by /projects/.../attachment/...
    on demand when the user clicks Download.
    """
    sources = (result or {}).get("sources") or []
    if not sources:
        return

    email_ids = [s.get("id") for s in sources
                 if s.get("kind", "email") == "email" and s.get("id")]
    if not email_ids:
        return
    try:
        with db() as c:
            placeholders = ",".join("?" * len(email_ids))
            rows = c.execute(
                f"SELECT id, body_text FROM emails "
                f"WHERE project_id=? AND id IN ({placeholders})",
                (pid, *email_ids),
            ).fetchall()
        body_by_id = {r["id"]: (r["body_text"] or "") for r in rows}
        for s in sources:
            if s.get("kind", "email") != "email":
                continue
            full_body = body_by_id.get(s.get("id"), "").strip()
            if full_body:
                s["body_full"]    = full_body
                s["body_preview"] = (full_body[:280] + "…") if len(full_body) > 280 else full_body
            # else: leave the key_info-derived preview alone
    except Exception as e:
        print(f"  [Chat] body hydration error: {e}")


@app.get("/projects/{pid}/chat/stream")
def chat_stream(pid: str, question: str, history: str = "[]",
                user: dict = Depends(get_current_user)):
    import json as _json
    require_project(pid, user["id"])
    try:
        hist = _json.loads(history) if history else []
    except Exception:
        hist = []

    def event_stream():
        try:
            for chunk in kg.chat_query_stream(pid, question, history=hist):
                yield chunk
        except Exception as e:
            yield f"data:{_json.dumps({'error': str(e)})}\n\n"

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control":               "no-cache",
            "X-Accel-Buffering":           "no",
            "Access-Control-Allow-Origin": "*",
        }
    )


# ══════════════════════════════════════════════════════════════
#  PST UPLOAD  (unchanged from previous version, minus minor cleanup)
# ══════════════════════════════════════════════════════════════

@app.get("/pst/support")
def pst_support(user: dict = Depends(get_current_user)):
    return check_pst_support()


_pst_progress: dict = {}
_pst_progress_lock = threading.Lock()


@app.post("/projects/{pid}/upload-pst")
async def upload_pst(
    pid: str,
    background_tasks: BackgroundTasks,
    file: UploadFile = File(...),
    user: dict = Depends(get_current_user)
):
    import base64, hashlib
    require_project(pid, user["id"])

    if not file.filename.lower().endswith(".pst"):
        raise HTTPException(400, "Only .pst files are accepted")

    tmp_dir  = tempfile.mkdtemp(prefix="dcil_pst_")
    pst_path = os.path.join(tmp_dir, file.filename)

    try:
        with open(pst_path, "wb") as f:
            shutil.copyfileobj(file.file, f)
    except Exception as e:
        shutil.rmtree(tmp_dir, ignore_errors=True)
        raise HTTPException(500, f"Failed to save PST file: {e}")

    file_size_mb = os.path.getsize(pst_path) / (1024 * 1024)
    print(f"  [PST] Saved {file.filename} ({file_size_mb:.1f} MB) for project {pid}")

    with _pst_progress_lock:
        _pst_progress[pid] = {
            "status":    "extracting",
            "extracted": 0,
            "stored":    0,
            "skipped":   0,
            "error":     None,
            "filename":  file.filename,
        }

    def run_pst():
        try:
            def progress_cb(count: int):
                with _pst_progress_lock:
                    if pid in _pst_progress:
                        _pst_progress[pid]["extracted"] = count

            emails = extract_emails_from_pst(pst_path, progress_cb)
            print(f"  [PST] Extracted {len(emails)} emails from {file.filename}")

            with _pst_progress_lock:
                _pst_progress[pid]["status"]    = "storing"
                _pst_progress[pid]["extracted"] = len(emails)

            stored = 0
            skipped = 0
            att_stored = 0

            with db() as c:
                for e in emails:
                    eid = str(uuid.uuid4())

                    if e.get("messageId"):
                        exists = c.execute(
                            "SELECT id FROM emails WHERE project_id=? AND message_id=?",
                            (pid, e["messageId"])
                        ).fetchone()
                        if exists:
                            skipped += 1
                            continue

                    att_names = [a["name"] for a in e.get("attachments", []) if a.get("name")]

                    c.execute("""
                        INSERT OR IGNORE INTO emails
                        (id,project_id,message_id,conversation_id,subject,sender_name,
                         sender_email,date_time,body_text,to_list,cc_list,attachments,
                         attachment_names,attachment_count,folder,added_at)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    """, (
                        eid, pid,
                        e.get("messageId",""), e.get("conversationId",""),
                        e.get("subject","(no subject)"),
                        e.get("senderName",""), e.get("senderEmail",""),
                        e.get("dateTime",""), e.get("bodyText",""),
                        json.dumps(e.get("to",[])),
                        json.dumps(e.get("cc",[])),
                        json.dumps([{"name": a["name"]} for a in e.get("attachments",[]) if a.get("name")]),
                        json.dumps(att_names),
                        len(att_names),
                        e.get("folder","PST"),
                        datetime.utcnow().isoformat()
                    ))
                    stored += 1

                    for att in e.get("attachments", []):
                        if not att.get("name") or not att.get("data_b64"):
                            continue

                        try:
                            raw = base64.b64decode(att["data_b64"])
                            sha = hashlib.sha256(raw).hexdigest()
                        except Exception:
                            sha = ""

                        acid = str(uuid.uuid4())
                        db_b64, blob_path = store_attachment_blob(pid, acid, att["data_b64"])

                        c.execute("""
                            INSERT OR IGNORE INTO attachment_contents
                            (id, email_id, project_id, filename, file_size,
                             data_b64, blob_path, content_sha256,
                             extraction_status, added_at)
                            VALUES (?,?,?,?,?,?,?,?,'pending',?)
                        """, (
                            acid, eid, pid,
                            att["name"], att.get("size", 0) or 0,
                            db_b64, blob_path, sha,
                            datetime.utcnow().isoformat()
                        ))
                        att_stored += 1

                    with _pst_progress_lock:
                        if pid in _pst_progress:
                            _pst_progress[pid]["stored"]  = stored
                            _pst_progress[pid]["skipped"] = skipped

            with _pst_progress_lock:
                _pst_progress[pid] = {
                    "status":    "done",
                    "extracted": len(emails),
                    "stored":    stored,
                    "skipped":   skipped,
                    "att_stored": att_stored,
                    "error":     None,
                    "filename":  file.filename,
                }
            print(f"  [PST] Done: {stored} emails, {att_stored} attachments, {skipped} dupes skipped")

        except Exception as e:
            import traceback; traceback.print_exc()
            with _pst_progress_lock:
                _pst_progress[pid] = {
                    "status": "error",
                    "error":  str(e),
                    "extracted": 0, "stored": 0, "skipped": 0,
                    "filename": file.filename,
                }
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)

    background_tasks.add_task(run_pst)
    return {
        "message":  "PST upload started",
        "filename": file.filename,
        "size_mb":  round(file_size_mb, 1),
    }


@app.get("/projects/{pid}/pst-status")
def pst_status(pid: str, user: dict = Depends(get_current_user)):
    require_project(pid, user["id"])
    with _pst_progress_lock:
        return _pst_progress.get(pid, {"status": "idle"})


if __name__ == "__main__":
    print("\n" + "="*60)
    print("  DCIL Mail KG  —  Backend v3.1 (Folder Ingest)")
    print("="*60)
    print(f"  Text Generation : {GENERATION_MODEL}  ← emails + docs")
    print(f"  Vision Analysis : {VISION_MODEL}     ← images")
    print(f"  Chat Q&A        : {CHAT_MODEL}  ← interactive queries")
    print(f"  Embeddings      : {EMBED_MODEL}  ← semantic retrieval")
    print(f"  Neo4j           : {NEO4J_URI}")
    print(f"  LanceDB         : {LANCE_PATH}")
    print(f"  Blob storage    : {'filesystem' if STORE_BLOBS_ON_FS else 'SQLite'}")
    print(f"  Ingest          : POST /projects/<id>/ingest-from-folder")
    print(f"  Health          : http://localhost:8000/health")
    print(f"  Docs            : http://localhost:8000/docs")
    print("="*60 + "\n")
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=False)