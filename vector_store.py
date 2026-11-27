"""
DCIL Mail KG — Vector Store
============================
Thin wrapper around LanceDB for chunk-level embeddings with project scoping.

Design decisions:
  - Two tables: email_chunks + attachment_chunks (same schema)
    Keeps query routing simple when question is clearly about attachments
    ("what's in the spec doc") vs mixed ("what did we decide").
  - project_id is ALWAYS a WHERE filter — hard tenant boundary.
    Same pattern as NSW zone filtering in GeeqoAI.
  - chunk_id is a stable sha256 of (email_id, chunk_index, text) so
    re-ingestion is idempotent.
  - Embedding function accepts batches — caller batches, we don't.
  - Delete-on-project-delete is explicit (no cascade from SQLite).
"""

from __future__ import annotations

import os
import hashlib
from pathlib import Path
from typing import Optional, Iterable

import lancedb
import pyarrow as pa
import numpy as np
import requests


# ─── Embedding provider ────────────────────────────────────────────────────────

class OllamaEmbedder:
    """
    Local Ollama embeddings. Batches internally for throughput.

    We use nomic-embed-text: 768 dims, 137M params, ~0.1s per chunk on M6000.
    Keep it on the same Ollama instance as the chat model — no extra service.
    """
    DIM = 768

    def __init__(self, url: str = "http://localhost:11434",
                 model: str = "nomic-embed-text",
                 timeout: int = 60):
        self.url     = url.rstrip("/")
        self.model   = model
        self.timeout = timeout

    # nomic-embed-text has a 2048-token context window. We leave headroom
    # for the model's special tokens and encoding overhead.
    MAX_EMBED_TOKENS = 1800

    def _truncate_to_tokens(self, text: str, max_tokens: int) -> str:
        """Truncate text to ~max_tokens using tiktoken if available,
        falling back to a conservative char-based estimate (1 token ≈ 3.5
        chars for dense text — less than the typical 4)."""
        if not text:
            return ""
        try:
            import tiktoken
            enc = tiktoken.get_encoding("cl100k_base")
            tokens = enc.encode(text)
            if len(tokens) <= max_tokens:
                return text
            return enc.decode(tokens[:max_tokens])
        except Exception:
            # Conservative char-based fallback: assume 3 chars/token
            # for dense text (tables, URLs, code).
            max_chars = max_tokens * 3
            return text[:max_chars] if len(text) > max_chars else text

    def embed(self, texts: list[str]) -> list[list[float]]:
        """
        Embed a list of texts. Calls Ollama once per text — the
        /api/embeddings endpoint is single-input only as of Ollama 0.3.

        Token-safe truncation + retry on context-length errors keeps
        us within the embedder's window even for dense PDF chunks.
        """
        if not texts:
            return []
        out: list[list[float]] = []
        for t in texts:
            t = (t or "").strip()
            if not t:
                out.append([0.0] * self.DIM)
                continue

            # Token-aware pre-truncation
            input_text = self._truncate_to_tokens(t, self.MAX_EMBED_TOKENS)

            vec = self._embed_one_with_retry(input_text)
            out.append(vec if vec else [0.0] * self.DIM)
        return out

    def _embed_one_with_retry(self, text: str,
                              max_retries: int = 2) -> list[float] | None:
        """Post one embed request. On 'context length exceeded' errors,
        halve the input and retry up to max_retries times."""
        current = text
        for attempt in range(max_retries + 1):
            try:
                r = requests.post(
                    f"{self.url}/api/embeddings",
                    json={
                        "model":      self.model,
                        "prompt":     current,
                        "keep_alive": "30m",
                    },
                    timeout=self.timeout,
                )
                if r.ok:
                    emb = r.json().get("embedding", [])
                    if len(emb) == self.DIM:
                        return emb
                    print(f"  [Embed] Dim mismatch: got {len(emb)}, expected {self.DIM}")
                    return None

                # Non-200: check if it's a context-length error we can retry
                body = r.text[:200]
                if r.status_code == 500 and "context length" in body.lower():
                    # Halve and retry
                    new_len = max(100, len(current) // 2)
                    if new_len < len(current) and attempt < max_retries:
                        print(f"  [Embed] Context overflow — retry at {new_len} chars")
                        current = current[:new_len]
                        continue
                print(f"  [Embed] HTTP {r.status_code}: {body}")
                return None
            except Exception as e:
                print(f"  [Embed] Error: {e}")
                return None
        return None

    def embed_one(self, text: str) -> list[float]:
        return self.embed([text])[0]

    def check(self) -> bool:
        try:
            r = requests.get(f"{self.url}/api/tags", timeout=5)
            models = [m["name"] for m in r.json().get("models", [])]
            found = any(self.model.split(":")[0] in m for m in models)
            if found:
                print(f"  ✅  Embedder: {self.model} ready ({self.DIM}d)")
                return True
            print(f"  ⚠️  Embedder: '{self.model}' not found. Run: ollama pull {self.model}")
            return False
        except Exception as e:
            print(f"  ⚠️  Embedder not reachable: {e}")
            return False


# ─── LanceDB schema ────────────────────────────────────────────────────────────

def _schema(dim: int) -> pa.Schema:
    """
    Shared schema for email_chunks and attachment_chunks.

    We denormalise sender/date/filename here so we can do pre-filter
    queries (e.g. "chunks from Rajesh in April") without joining SQLite.
    This duplicates data but keeps hot-path latency <50ms.
    """
    return pa.schema([
        pa.field("chunk_id",      pa.string()),
        pa.field("project_id",    pa.string()),
        pa.field("email_id",      pa.string()),
        pa.field("attachment_id", pa.string()),      # "" for email chunks
        pa.field("filename",      pa.string()),      # "" for email chunks
        pa.field("subject",       pa.string()),
        pa.field("sender_name",   pa.string()),
        pa.field("sender_email",  pa.string()),
        pa.field("date_time",     pa.string()),      # ISO or empty
        pa.field("modality",      pa.string()),      # "email" | "doc" | "image"
        pa.field("chunk_index",   pa.int32()),
        pa.field("chunk_text",    pa.string()),
        pa.field("vector",        pa.list_(pa.float32(), dim)),
    ])


# ─── Chunk ID helper ───────────────────────────────────────────────────────────

def make_chunk_id(email_id: str, attachment_id: str, chunk_index: int,
                  text: str) -> str:
    """
    Deterministic chunk ID. Same email + same chunk position + same text
    → same ID. Idempotent re-ingestion.
    """
    h = hashlib.sha256()
    h.update(email_id.encode())
    h.update(b":")
    h.update(attachment_id.encode())
    h.update(b":")
    h.update(str(chunk_index).encode())
    h.update(b":")
    h.update((text or "")[:512].encode())
    return h.hexdigest()[:32]


# ─── Vector store ──────────────────────────────────────────────────────────────

class VectorStore:
    """
    LanceDB-backed vector store for email + attachment chunks.

    Usage:
        vs = VectorStore(db_path="./lance_db", embedder=OllamaEmbedder())
        vs.upsert_email_chunks(project_id, [...])
        vs.upsert_attachment_chunks(project_id, [...])
        hits = vs.search(project_id, "who approved the budget", k=20)
        vs.delete_project(project_id)
    """
    EMAIL_TABLE = "email_chunks"
    ATT_TABLE   = "attachment_chunks"

    def __init__(self, db_path: str = "./lance_db",
                 embedder: Optional[OllamaEmbedder] = None):
        self.db_path = str(Path(db_path).resolve())
        Path(self.db_path).mkdir(parents=True, exist_ok=True)

        self.embedder = embedder or OllamaEmbedder()
        self.dim      = self.embedder.DIM

        self.db = lancedb.connect(self.db_path)
        self._ensure_tables()

    def _ensure_tables(self):
        existing = set(self._list_table_names())
        schema   = _schema(self.dim)
        for tname in (self.EMAIL_TABLE, self.ATT_TABLE):
            if tname not in existing:
                self.db.create_table(tname, schema=schema, mode="create")
                print(f"  [VectorStore] Created table: {tname}")

    def _list_table_names(self) -> list[str]:
        """
        LanceDB versions return different shapes from list_tables():
          - 0.5.x:  list[str]
          - 0.6+:   ListTablesResponse with .tables attribute
          - some builds wrap in an iterator of (key, value) tuples
        Normalise all of them to list[str].
        """
        try:
            result = self.db.list_tables()
        except AttributeError:
            # Very old versions — fall back to the deprecated name
            result = self.db.table_names()

        # Case 1: already a list of strings
        if isinstance(result, list) and (not result or isinstance(result[0], str)):
            return result

        # Case 2: ListTablesResponse with .tables attribute
        if hasattr(result, "tables"):
            tables_attr = result.tables
            if isinstance(tables_attr, list):
                return [str(t) for t in tables_attr]

        # Case 3: iterable of (key, value) tuples — pull out 'tables'
        try:
            as_dict = dict(result)
            if "tables" in as_dict and isinstance(as_dict["tables"], list):
                return [str(t) for t in as_dict["tables"]]
        except Exception:
            pass

        # Case 4: plain iterable of strings
        try:
            return [str(x) for x in result]
        except Exception:
            return []

    # ── Upsert ────────────────────────────────────────────────────────────────
    def _upsert(self, table_name: str, rows: list[dict]):
        """
        Upsert rows. LanceDB doesn't have true upsert; we delete-then-add by
        chunk_id. For idempotent re-ingestion this is correct.
        """
        if not rows:
            return
        tbl = self.db.open_table(table_name)
        ids = [r["chunk_id"] for r in rows]
        if ids:
            # Delete existing rows with these IDs (noop if none match)
            id_list = ",".join(f"'{i}'" for i in ids)
            try:
                tbl.delete(f"chunk_id IN ({id_list})")
            except Exception as e:
                # Empty table raises; ignore
                pass
        tbl.add(rows)

    def upsert_email_chunks(self, project_id: str, chunks: list[dict]):
        """
        chunks: list of dicts with keys:
            email_id, subject, sender_name, sender_email, date_time,
            chunk_index, chunk_text
        """
        if not chunks:
            return
        texts = [c["chunk_text"] for c in chunks]
        vecs  = self.embedder.embed(texts)

        rows = []
        for c, v in zip(chunks, vecs):
            cid = make_chunk_id(c["email_id"], "", c["chunk_index"], c["chunk_text"])
            rows.append({
                "chunk_id":      cid,
                "project_id":    project_id,
                "email_id":      c["email_id"],
                "attachment_id": "",
                "filename":      "",
                "subject":       c.get("subject", "") or "",
                "sender_name":   c.get("sender_name", "") or "",
                "sender_email":  c.get("sender_email", "") or "",
                "date_time":     c.get("date_time", "") or "",
                "modality":      "email",
                "chunk_index":   int(c["chunk_index"]),
                "chunk_text":    c["chunk_text"],
                "vector":        v,
            })
        self._upsert(self.EMAIL_TABLE, rows)
        print(f"  [VectorStore] Upserted {len(rows)} email chunks")

    def upsert_attachment_chunks(self, project_id: str, chunks: list[dict]):
        """
        chunks: list of dicts with keys:
            email_id, attachment_id, filename, subject, sender_name,
            sender_email, date_time, chunk_index, chunk_text, modality
            (modality = "doc" for text attachments, "image" for VLM summaries)
        """
        if not chunks:
            return
        texts = [c["chunk_text"] for c in chunks]
        vecs  = self.embedder.embed(texts)

        rows = []
        for c, v in zip(chunks, vecs):
            cid = make_chunk_id(
                c["email_id"], c.get("attachment_id", ""),
                c["chunk_index"], c["chunk_text"]
            )
            rows.append({
                "chunk_id":      cid,
                "project_id":    project_id,
                "email_id":      c["email_id"],
                "attachment_id": c.get("attachment_id", "") or "",
                "filename":      c.get("filename", "") or "",
                "subject":       c.get("subject", "") or "",
                "sender_name":   c.get("sender_name", "") or "",
                "sender_email":  c.get("sender_email", "") or "",
                "date_time":     c.get("date_time", "") or "",
                "modality":      c.get("modality", "doc"),
                "chunk_index":   int(c["chunk_index"]),
                "chunk_text":    c["chunk_text"],
                "vector":        v,
            })
        self._upsert(self.ATT_TABLE, rows)
        print(f"  [VectorStore] Upserted {len(rows)} attachment chunks")

    # ── Search ────────────────────────────────────────────────────────────────
    def search(self, project_id: str, query: str, k: int = 20,
               sender_filter: Optional[str] = None,
               date_prefix: Optional[str] = None,
               include_emails: bool = True,
               include_attachments: bool = True) -> list[dict]:
        """
        Vector search across email + attachment chunks, project-scoped.

        sender_filter: optional substring match on sender_email/sender_name
        date_prefix:   optional prefix on date_time ("2026-04" for April)

        Returns list of dicts sorted by relevance.
        """
        if not query or not query.strip():
            return []

        qvec = self.embedder.embed_one(query)
        if not qvec or all(v == 0 for v in qvec):
            return []

        hits: list[dict] = []

        def _run(table_name: str):
            tbl = self.db.open_table(table_name)
            # Build WHERE clause — LanceDB uses SQL-like filtering
            where = [f"project_id = '{project_id}'"]
            if sender_filter:
                # escape single quotes
                sf = sender_filter.replace("'", "''").lower()
                where.append(
                    f"(LOWER(sender_email) LIKE '%{sf}%' OR "
                    f"LOWER(sender_name) LIKE '%{sf}%')"
                )
            if date_prefix:
                dp = date_prefix.replace("'", "''")
                where.append(f"date_time LIKE '{dp}%'")
            where_clause = " AND ".join(where)

            try:
                q = (tbl.search(qvec)
                        .where(where_clause)
                        .limit(k)
                        .to_list())
                for r in q:
                    # LanceDB returns _distance; lower = closer
                    r["_score"]  = 1.0 / (1.0 + float(r.get("_distance", 0)))
                    r["_source"] = table_name
                    hits.append(r)
            except Exception as e:
                print(f"  [VectorStore] Search error on {table_name}: {e}")

        if include_emails:
            _run(self.EMAIL_TABLE)
        if include_attachments:
            _run(self.ATT_TABLE)

        # Re-rank combined results by score, take top-k
        hits.sort(key=lambda r: r["_score"], reverse=True)
        return hits[:k]

    # ── Delete ────────────────────────────────────────────────────────────────
    def delete_project(self, project_id: str):
        """Remove ALL chunks for a project. Called when project is deleted."""
        for tname in (self.EMAIL_TABLE, self.ATT_TABLE):
            try:
                tbl = self.db.open_table(tname)
                tbl.delete(f"project_id = '{project_id}'")
            except Exception as e:
                print(f"  [VectorStore] Delete error on {tname}: {e}")
        print(f"  [VectorStore] Cleared project {project_id[:8]}...")

    def delete_email(self, project_id: str, email_id: str):
        """Remove chunks for a single email (used when re-ingesting)."""
        for tname in (self.EMAIL_TABLE, self.ATT_TABLE):
            try:
                tbl = self.db.open_table(tname)
                tbl.delete(
                    f"project_id = '{project_id}' AND email_id = '{email_id}'"
                )
            except Exception as e:
                print(f"  [VectorStore] Delete email error: {e}")

    # ── Stats ─────────────────────────────────────────────────────────────────
    def stats(self, project_id: Optional[str] = None) -> dict:
        out = {}
        for tname in (self.EMAIL_TABLE, self.ATT_TABLE):
            try:
                tbl = self.db.open_table(tname)
                if project_id:
                    df = tbl.to_pandas()
                    out[tname] = int((df["project_id"] == project_id).sum())
                else:
                    out[tname] = tbl.count_rows()
            except Exception:
                out[tname] = 0
        return out


# ─── Smoke test ────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    # Smoke test without Ollama — uses random vectors
    class _FakeEmbedder(OllamaEmbedder):
        def embed(self, texts):
            return [np.random.rand(self.DIM).astype(np.float32).tolist()
                    for _ in texts]

    import tempfile
    with tempfile.TemporaryDirectory() as td:
        vs = VectorStore(db_path=td, embedder=_FakeEmbedder())
        vs.upsert_email_chunks("pA", [{
            "email_id": "e1", "subject": "Test",
            "sender_name": "Rajesh", "sender_email": "r@x.com",
            "date_time": "2026-04-01T09:00:00",
            "chunk_index": 0, "chunk_text": "Hello world, the budget is approved.",
        }])
        hits = vs.search("pA", "budget", k=5)
        print(f"  Test: {len(hits)} hits, stats={vs.stats('pA')}")
        vs.delete_project("pA")
        print(f"  After delete: stats={vs.stats('pA')}")