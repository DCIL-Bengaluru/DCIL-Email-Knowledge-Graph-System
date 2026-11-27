"""
DCIL Mail KG — Graph Enhancements Module
==========================================
All 11 Neo4j GraphRAG improvements as standalone functions.
Each function takes the Neo4j driver (and optionally LLM/embedder)
so they integrate cleanly without modifying the existing KGBuilder class.

Enhancements:
  1. Text2Cypher Router — bypass LLM for structural queries
  2. Cross-document REFERENCES — link emails to docs they mention
  3. Email Thread Reconstruction — REPLY_TO links between emails
  4. Hybrid Retrieval — vector + graph traversal combined
  5. Person-Centric Intelligence — richer person queries
  6. Community Detection — topic clustering via graph algorithms
  7. Temporal Queries — time-range traversals
  8. Provenance Paths — show reasoning chain in answers
  9. Contradiction Detection — flag conflicting info
 10. Graph Visualization — data for visual exploration
 11. Smart Auto-linking — cross-reference on upload

Usage in graph_builder.py:
    from graph_enhancements import GraphEnhancements
    # In KGBuilder.__init__:
    self.enhancements = GraphEnhancements(self.driver, self.llm, self.embedder)
"""

import re
import json
from datetime import datetime, timedelta
from typing import Optional


# ══════════════════════════════════════════════════════════════════════════════
#  KEYWORD-BASED SEARCH SCOPE DETECTION
# ══════════════════════════════════════════════════════════════════════════════

# Map user keywords to search scope + doc_type filter
DOC_TYPE_KEYWORDS = {
    "feedback":        {"scope": "project_doc", "doc_types": ["feedback"], "filename_patterns": ["feedback", "client_comment", "client comment"]},
    "client comment":  {"scope": "project_doc", "doc_types": ["feedback"], "filename_patterns": ["feedback", "client_comment", "client comment"]},
    "scope":           {"scope": "project_doc", "doc_types": ["scope"], "filename_patterns": ["scope"]},
    "query document":  {"scope": "project_doc", "doc_types": ["query"], "filename_patterns": ["query"]},
    "query":           {"scope": "project_doc", "doc_types": ["query"], "filename_patterns": ["query"]},
    "specification":   {"scope": "project_doc", "doc_types": ["specification"], "filename_patterns": ["specification", "format_spec"]},
    "protocol":        {"scope": "project_doc", "doc_types": ["protocol"], "filename_patterns": ["protocol"]},
    "mom":             {"scope": "project_doc", "doc_types": ["mom/training"], "filename_patterns": ["meeting", "minutes", "mom"]},
    "meeting":         {"scope": "project_doc", "doc_types": ["mom/training"], "filename_patterns": ["meeting", "minutes", "mom"]},
    "minutes":         {"scope": "project_doc", "doc_types": ["mom/training"], "filename_patterns": ["meeting", "minutes", "mom"]},
    "work order":      {"scope": "project_doc", "doc_types": ["work order"], "filename_patterns": ["work_order"]},
    "estimation":      {"scope": "project_doc", "doc_types": ["estimation"], "filename_patterns": ["estimation"]},
    "risk":            {"scope": "project_doc", "doc_types": ["risk register"], "filename_patterns": ["risk"]},
    "best practice":   {"scope": "project_doc", "doc_types": ["best practices"], "filename_patterns": ["best_practice"]},
    "report":          {"scope": "project_doc", "doc_types": ["report"], "filename_patterns": ["report"]},
}


def detect_search_scope(question: str) -> dict:
    """
    Detect search scope from user question keywords.

    Returns:
        {
            "scope": "all" | "email_only" | "project_doc" | "attachment_only",
            "doc_types": [...],           # for project_doc scope
            "filename_patterns": [...],   # for project_doc scope
        }
    """
    q_lower = question.lower().strip()

    # ── Email-only scope ─────────────────────────────────────────
    email_keywords = [
        r"\bemail[s]?\b", r"\bmail[s]?\b", r"\bmessage[s]?\b",
        r"\bcommunication[s]?\b", r"\bcorrespondence\b",
        r"\bin (?:the )?email[s]?\b", r"\bfrom (?:the )?email[s]?\b",
    ]
    for pattern in email_keywords:
        if re.search(pattern, q_lower):
            return {"scope": "email_only", "doc_types": [], "filename_patterns": []}

    # ── Project document scope (by doc_type keyword) ─────────────
    # Check longest keyword first to avoid partial matches
    sorted_keywords = sorted(DOC_TYPE_KEYWORDS.keys(), key=len, reverse=True)
    for keyword in sorted_keywords:
        if keyword in q_lower:
            info = DOC_TYPE_KEYWORDS[keyword]
            return {
                "scope": info["scope"],
                "doc_types": info["doc_types"],
                "filename_patterns": info["filename_patterns"],
            }

    # ── Attachment-only scope ────────────────────────────────────
    attachment_keywords = [r"\battachment[s]?\b", r"\battached file[s]?\b"]
    for pattern in attachment_keywords:
        if re.search(pattern, q_lower):
            return {"scope": "attachment_only", "doc_types": [], "filename_patterns": []}

    # Default: search everything
    return {"scope": "all", "doc_types": [], "filename_patterns": []}


# ══════════════════════════════════════════════════════════════════════════════
#  ENHANCEMENT 1: TEXT2CYPHER ROUTER
# ══════════════════════════════════════════════════════════════════════════════

# Patterns that indicate a structural query (answerable by Cypher alone)
STRUCTURAL_PATTERNS = [
    # Counting
    (r"\bhow many (emails?|mails?|messages?)\b", "count_emails"),
    (r"\bhow many (documents?|files?|pdfs?|attachments?)\b", "count_docs"),
    (r"\bhow many (decisions?|action items?|queries?|questions?)\b", "count_entities"),
    # Listing
    (r"\blist (?:all |the )?(decisions?|action items?|tasks?|queries?)\b", "list_entities"),
    (r"\blist (?:all |the )?(people|persons?|team members?|senders?)\b", "list_people"),
    (r"\blist (?:all |the )?(documents?|files?|attachments?)\b", "list_docs"),
    (r"\blist (?:all |the )?(emails?|mails?)\b", "list_emails"),
    # Who questions (structural)
    (r"\bwho (?:sent|wrote|authored) (?:the )?most\b", "top_senders"),
    (r"\bwho (?:is |are )?(?:involved|participating|mentioned)\b", "list_people"),
    # Statistics
    (r"\b(?:summary|overview|statistics|stats) (?:of |for )?(?:the |this )?project\b", "project_stats"),
    (r"\bproject (?:summary|overview|statistics|stats)\b", "project_stats"),
]

CYPHER_TEMPLATES = {
    "count_emails": """
        MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
        RETURN count(e) as total_emails
    """,
    "count_docs": """
        MATCH (d:ProjectDocument {project_id:$pid})
        RETURN count(d) as total_documents
    """,
    "count_entities": {
        "decisions": """
            MATCH (:Email)-[:BELONGS_TO]->(:Project {id:$pid})
            MATCH (e)-[:CONTAINS_DECISION]->(d:Decision)
            RETURN count(d) as total
        """,
        "action items": """
            MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
            MATCH (e)-[:HAS_ACTION_ITEM]->(a:ActionItem)
            RETURN count(a) as total
        """,
        "queries": """
            MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
            MATCH (e)-[:RAISES_QUERY]->(q:Query)
            RETURN count(q) as total
        """,
    },
    "list_entities": {
        "decisions": """
            MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
            MATCH (e)-[:CONTAINS_DECISION]->(d:Decision)
            RETURN d.description as decision, d.made_by as made_by,
                   e.subject as email_subject, e.date_time as date
            ORDER BY e.date_time DESC
        """,
        "action items": """
            MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
            MATCH (e)-[:HAS_ACTION_ITEM]->(a:ActionItem)
            RETURN a.task as task, a.assigned_to as assigned_to,
                   a.deadline as deadline, e.subject as email_subject,
                   e.date_time as date
            ORDER BY e.date_time DESC
        """,
        "queries": """
            MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
            MATCH (e)-[:RAISES_QUERY]->(q:Query)
            RETURN q.question as question, q.status as status,
                   e.subject as email_subject, e.date_time as date
            ORDER BY e.date_time DESC
        """,
    },
    "list_people": """
        MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
        MATCH (p:Person)-[:MENTIONED_IN|SENT_BY]-(e)
        WITH p, count(DISTINCT e) as email_count,
             collect(DISTINCT e.subject)[..5] as recent_subjects
        RETURN p.name as name, p.email as email, p.role as role,
               email_count, recent_subjects
        ORDER BY email_count DESC
    """,
    "list_docs": """
        MATCH (d:ProjectDocument {project_id:$pid})
        RETURN d.filename as filename, d.doc_type as doc_type,
               d.version as version, d.added_at as added_at
        ORDER BY d.added_at DESC
    """,
    "list_emails": """
        MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
        OPTIONAL MATCH (e)-[:SENT_BY]->(p:Person)
        RETURN e.subject as subject, p.name as sender,
               e.date_time as date, e.email_type as type
        ORDER BY e.date_time DESC
    """,
    "top_senders": """
        MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
        MATCH (e)-[:SENT_BY]->(p:Person)
        WITH p, count(e) as sent_count
        RETURN p.name as name, p.email as email, sent_count
        ORDER BY sent_count DESC LIMIT 10
    """,
    "project_stats": """
        MATCH (proj:Project {id:$pid})
        OPTIONAL MATCH (e:Email)-[:BELONGS_TO]->(proj)
        WITH proj, count(DISTINCT e) as email_count
        OPTIONAL MATCH (d:ProjectDocument {project_id:$pid})
        WITH proj, email_count, count(DISTINCT d) as doc_count
        OPTIONAL MATCH (e2:Email)-[:BELONGS_TO]->(proj)
        OPTIONAL MATCH (e2)-[:CONTAINS_DECISION]->(dec:Decision)
        WITH proj, email_count, doc_count, count(DISTINCT dec) as decision_count
        OPTIONAL MATCH (e3:Email)-[:BELONGS_TO]->(proj)
        OPTIONAL MATCH (e3)-[:HAS_ACTION_ITEM]->(ai:ActionItem)
        WITH proj, email_count, doc_count, decision_count, count(DISTINCT ai) as action_count
        OPTIONAL MATCH (e4:Email)-[:BELONGS_TO]->(proj)
        OPTIONAL MATCH (e4)-[:RAISES_QUERY]->(q:Query)
        WITH proj, email_count, doc_count, decision_count, action_count, count(DISTINCT q) as query_count
        OPTIONAL MATCH (p:Person)-[:MENTIONED_IN|SENT_BY]-(e5:Email)-[:BELONGS_TO]->(proj)
        RETURN proj.name as project_name,
               email_count, doc_count, decision_count,
               action_count, query_count,
               count(DISTINCT p) as people_count
    """,
}


def text2cypher_route(driver, project_id: str, question: str) -> Optional[dict]:
    """
    Check if the question can be answered directly via Cypher.
    Returns {answer: str, source: "graph_direct"} or None if not routable.
    """
    q_lower = question.lower().strip()

    for pattern, template_key in STRUCTURAL_PATTERNS:
        if re.search(pattern, q_lower):
            return _execute_cypher_template(driver, project_id, q_lower, template_key)

    return None


def _execute_cypher_template(driver, pid, q_lower, template_key):
    """Execute a Cypher template and format the result as a human-readable answer."""
    try:
        template = CYPHER_TEMPLATES.get(template_key)
        if template is None:
            return None

        # Handle sub-templates (decisions vs action items vs queries)
        if isinstance(template, dict):
            # Find which sub-key matches
            matched_sub = None
            for sub_key in template:
                if sub_key.replace("_", " ") in q_lower or sub_key.rstrip("s") in q_lower:
                    matched_sub = sub_key
                    break
            if not matched_sub:
                matched_sub = list(template.keys())[0]  # default to first
            template = template[matched_sub]

        with driver.session() as s:
            results = [dict(r) for r in s.run(template, pid=pid)]

        if not results:
            return None

        # Format results as readable answer
        answer = _format_cypher_results(template_key, results)
        return {
            "answer": answer,
            "sources": [],
            "history": [],
            "route": "text2cypher",
        }
    except Exception as e:
        print(f"  [Text2Cypher] Error: {e}")
        return None


def _format_cypher_results(template_key, results):
    """Format Cypher results into a human-readable answer."""
    if not results:
        return "No results found."

    if template_key.startswith("count_"):
        row = results[0]
        val = list(row.values())[0]
        key = list(row.keys())[0].replace("_", " ")
        return f"There are **{val}** {key} in this project."

    if template_key == "project_stats":
        r = results[0]
        parts = [f"**Project: {r.get('project_name', 'Unknown')}**\n"]
        parts.append(f"- Emails: {r.get('email_count', 0)}")
        parts.append(f"- Project Documents: {r.get('doc_count', 0)}")
        parts.append(f"- People Involved: {r.get('people_count', 0)}")
        parts.append(f"- Decisions Made: {r.get('decision_count', 0)}")
        parts.append(f"- Action Items: {r.get('action_count', 0)}")
        parts.append(f"- Open Queries: {r.get('query_count', 0)}")
        return "\n".join(parts)

    if template_key == "top_senders":
        lines = ["**Top email senders:**\n"]
        for i, r in enumerate(results, 1):
            lines.append(f"{i}. {r.get('name', '?')} ({r.get('email', '')}) — {r.get('sent_count', 0)} emails")
        return "\n".join(lines)

    if template_key == "list_people":
        lines = ["**People involved in this project:**\n"]
        for r in results:
            name = r.get("name", "?")
            role = r.get("role", "")
            count = r.get("email_count", 0)
            role_str = f" ({role})" if role else ""
            lines.append(f"- {name}{role_str} — mentioned in {count} email(s)")
        return "\n".join(lines)

    if template_key == "list_emails":
        lines = ["**Emails in this project:**\n"]
        for r in results:
            subj = r.get("subject", "(no subject)")
            sender = r.get("sender", "?")
            date = (r.get("date") or "")[:10]
            lines.append(f"- [{date}] {subj} — from {sender}")
        return "\n".join(lines)

    if template_key == "list_docs":
        lines = ["**Project documents:**\n"]
        for r in results:
            fn = r.get("filename", "?")
            dt = r.get("doc_type", "")
            ver = r.get("version", "")
            dt_str = f" [{dt}" + (f" {ver}]" if ver else "]") if dt else ""
            lines.append(f"- {fn}{dt_str}")
        return "\n".join(lines)

    # Generic list for decisions, action items, queries
    if template_key == "list_entities":
        lines = []
        for r in results:
            parts = []
            for k, v in r.items():
                if v and k not in ("date",):
                    parts.append(f"{k.replace('_', ' ').title()}: {v}")
            date = (r.get("date") or "")[:10]
            if date:
                parts.append(f"Date: {date}")
            lines.append("- " + " | ".join(parts))
        return "\n".join(lines) if lines else "No items found."

    # Fallback
    return json.dumps(results, indent=2, default=str)[:2000]


# ══════════════════════════════════════════════════════════════════════════════
#  ENHANCEMENT 2: CROSS-DOCUMENT REFERENCES
# ══════════════════════════════════════════════════════════════════════════════

def link_emails_to_documents(driver, project_id: str):
    """
    Create REFERENCES relationships between Emails and ProjectDocuments
    when email body or subject mentions a document filename or title.
    Run after KG generation completes.
    """
    count = 0
    try:
        with driver.session() as s:
            # Get all project document filenames
            docs = s.run("""
                MATCH (d:ProjectDocument {project_id:$pid})
                RETURN d.id as id, d.filename as filename
            """, pid=project_id).data()

            # Get all email subjects and key_info
            emails = s.run("""
                MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                RETURN e.id as id, e.subject as subject, e.key_info as key_info
            """, pid=project_id).data()

            for doc in docs:
                doc_fn = (doc.get("filename") or "").lower()
                # Extract meaningful keywords from filename
                # "2026_03_04-DCIL_INES_Format_Specification.pdf" →
                # ["ines", "format", "specification"]
                doc_words = set(re.findall(r'[a-zA-Z]{3,}', doc_fn.lower()))
                doc_words -= {"pdf", "docx", "xlsx", "csv", "the", "and", "for"}

                if len(doc_words) < 2:
                    continue

                for email in emails:
                    email_text = (
                        (email.get("subject") or "") + " " +
                        (email.get("key_info") or "")
                    ).lower()

                    # Check if at least 2 meaningful doc words appear in email
                    matches = sum(1 for w in doc_words if w in email_text)
                    if matches >= 2:
                        try:
                            s.run("""
                                MATCH (e:Email {id:$eid})
                                MATCH (d:ProjectDocument {id:$did})
                                MERGE (e)-[:REFERENCES]->(d)
                            """, eid=email["id"], did=doc["id"])
                            count += 1
                        except Exception:
                            pass

        print(f"  [CrossDoc] Created {count} REFERENCES link(s) for project {project_id[:8]}")
    except Exception as e:
        print(f"  [CrossDoc] Error: {e}")
    return count


# ══════════════════════════════════════════════════════════════════════════════
#  ENHANCEMENT 3: EMAIL THREAD RECONSTRUCTION
# ══════════════════════════════════════════════════════════════════════════════

def link_email_threads(driver, project_id: str):
    """
    Create REPLY_TO relationships between emails with related subjects.
    'RE: X' replies to the email with subject 'X'.
    Also creates THREAD_OF to link all emails in the same thread.
    """
    count = 0
    try:
        with driver.session() as s:
            emails = s.run("""
                MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                RETURN e.id as id, e.subject as subject, e.date_time as date
                ORDER BY e.date_time ASC
            """, pid=project_id).data()

            # Group by normalized thread subject
            threads = {}  # base_subject → [email_ids ordered by date]
            for e in emails:
                subj = (e.get("subject") or "").strip()
                # Normalize: strip RE:/FW: prefixes
                base = re.sub(r'^(RE|FW|FWD)\s*:\s*', '', subj, flags=re.IGNORECASE).strip()
                base_lower = base.lower()
                if base_lower not in threads:
                    threads[base_lower] = []
                threads[base_lower].append(e)

            # Create REPLY_TO links within each thread
            for base_subj, thread_emails in threads.items():
                if len(thread_emails) < 2:
                    continue

                # Sort by date
                thread_emails.sort(key=lambda x: x.get("date") or "")

                for i in range(1, len(thread_emails)):
                    prev_id = thread_emails[i - 1]["id"]
                    curr_id = thread_emails[i]["id"]
                    try:
                        s.run("""
                            MATCH (prev:Email {id:$prev_id})
                            MATCH (curr:Email {id:$curr_id})
                            MERGE (curr)-[:REPLY_TO]->(prev)
                        """, prev_id=prev_id, curr_id=curr_id)
                        count += 1
                    except Exception:
                        pass

                # Create THREAD_OF links (all emails in thread share a thread root)
                root_id = thread_emails[0]["id"]
                for e in thread_emails[1:]:
                    try:
                        s.run("""
                            MATCH (e:Email {id:$eid})
                            MATCH (root:Email {id:$root_id})
                            MERGE (e)-[:THREAD_OF]->(root)
                        """, eid=e["id"], root_id=root_id)
                    except Exception:
                        pass

        print(f"  [Threads] Created {count} REPLY_TO link(s) for project {project_id[:8]}")
    except Exception as e:
        print(f"  [Threads] Error: {e}")
    return count


# ══════════════════════════════════════════════════════════════════════════════
#  ENHANCEMENT 4: HYBRID RETRIEVAL (Vector + Graph in one query)
# ══════════════════════════════════════════════════════════════════════════════

def hybrid_retrieve(driver, vstore, project_id: str, question: str,
                    k: int = 5, seed_chunks: list = None) -> list[dict]:
    """
    Two-phase retrieval:
    Phase 1: Vector search for initial seed chunks (using existing LanceDB)
             OR use pre-fetched seed_chunks if provided.
    Phase 2: Graph expansion — for each seed, traverse to connected context
    Returns enriched chunks with graph context attached.
    """
    # Phase 1: Get seed chunks
    if seed_chunks is None:
        seed_chunks = vstore.search(project_id, question, k=k)

    if not seed_chunks:
        return []

    # Phase 2: Graph expansion — find connected context for each seed
    enriched = []
    seen_ids = set()

    try:
        with driver.session() as s:
            for chunk in seed_chunks:
                enriched_chunk = dict(chunk)  # copy
                email_id = chunk.get("email_id") or chunk.get("attachment_id")

                if email_id and email_id not in seen_ids:
                    seen_ids.add(email_id)

                    # Get connected graph context for this email
                    graph_ctx = s.run("""
                        MATCH (e:Email {id:$eid})

                        // Decisions from this email
                        OPTIONAL MATCH (e)-[:CONTAINS_DECISION]->(d:Decision)
                        WITH e, collect(DISTINCT d.description) as decisions

                        // Action items from this email
                        OPTIONAL MATCH (e)-[:HAS_ACTION_ITEM]->(a:ActionItem)
                        WITH e, decisions, collect(DISTINCT a.task) as actions

                        // Referenced documents
                        OPTIONAL MATCH (e)-[:REFERENCES]->(doc:ProjectDocument)
                        WITH e, decisions, actions,
                             collect(DISTINCT doc.filename) as ref_docs

                        // Thread context (previous email in thread)
                        OPTIONAL MATCH (e)-[:REPLY_TO]->(prev:Email)
                        WITH e, decisions, actions, ref_docs,
                             prev.subject as replying_to,
                             prev.key_info as prev_context

                        // Sender
                        OPTIONAL MATCH (e)-[:SENT_BY]->(p:Person)

                        RETURN decisions, actions, ref_docs,
                               replying_to, prev_context,
                               p.name as sender_name, p.role as sender_role
                    """, eid=email_id).data()

                    if graph_ctx:
                        ctx = graph_ctx[0]
                        # Append graph context to chunk text
                        graph_additions = []
                        if ctx.get("decisions"):
                            graph_additions.append(
                                f"[Decisions in this email: {'; '.join(ctx['decisions'][:3])}]"
                            )
                        if ctx.get("actions"):
                            graph_additions.append(
                                f"[Action items: {'; '.join(ctx['actions'][:3])}]"
                            )
                        if ctx.get("ref_docs"):
                            graph_additions.append(
                                f"[References documents: {', '.join(ctx['ref_docs'][:3])}]"
                            )
                        if ctx.get("replying_to"):
                            graph_additions.append(
                                f"[Reply to: {ctx['replying_to']}]"
                            )
                        if ctx.get("prev_context"):
                            graph_additions.append(
                                f"[Previous email context: {ctx['prev_context'][:200]}]"
                            )
                        if ctx.get("sender_role"):
                            enriched_chunk["sender_role"] = ctx["sender_role"]

                        if graph_additions:
                            enriched_chunk["graph_context"] = " ".join(graph_additions)

                enriched.append(enriched_chunk)
    except Exception as e:
        print(f"  [HybridRetrieval] Graph expansion error: {e}")
        return seed_chunks  # Fallback to plain vector results

    return enriched


# ══════════════════════════════════════════════════════════════════════════════
#  ENHANCEMENT 5: PERSON-CENTRIC INTELLIGENCE
# ══════════════════════════════════════════════════════════════════════════════

def person_intelligence(driver, project_id: str, person_name: str) -> dict:
    """
    Comprehensive profile for a person across all project communications.
    Returns their emails, decisions, action items, queries, and role.
    """
    try:
        with driver.session() as s:
            result = s.run("""
                MATCH (p:Person)-[:MENTIONED_IN|SENT_BY]-(e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                WHERE toLower(p.name) CONTAINS toLower($name)

                // Emails
                WITH p, collect(DISTINCT {
                    subject: e.subject, date: e.date_time, type: e.email_type
                }) as emails

                // Decisions made by this person
                OPTIONAL MATCH (p)<-[:MADE_BY]-(d:Decision)
                WITH p, emails, collect(DISTINCT d.description) as decisions_made

                // Action items assigned to this person
                OPTIONAL MATCH (a:ActionItem)
                WHERE toLower(a.assigned_to) CONTAINS toLower($name)
                WITH p, emails, decisions_made,
                     collect(DISTINCT {task: a.task, deadline: a.deadline}) as assigned_tasks

                RETURN p.name as name, p.email as email, p.role as role,
                       size(emails) as email_count,
                       emails[..10] as recent_emails,
                       decisions_made[..10] as decisions,
                       assigned_tasks[..10] as tasks
            """, pid=project_id, name=person_name).data()

            if result:
                return result[0]
            return {"error": f"Person '{person_name}' not found in project"}
    except Exception as e:
        print(f"  [PersonIntel] Error: {e}")
        return {"error": str(e)}


def enhanced_people_query(driver, project_id: str, question: str) -> Optional[dict]:
    """
    Check if question is person-centric and route to person intelligence.
    """
    q_lower = question.lower()

    # "What has <Name> done?" / "Tell me about <Name>" / "<Name>'s role"
    person_patterns = [
        r"(?:what has|tell me about|who is|describe)\s+([A-Z][a-z]+(?:\s+[A-Z][a-z]+)?)",
        r"([A-Z][a-z]+(?:\s+[A-Z][a-z]+)?)'s\s+(?:role|work|contribution|involvement|tasks|emails)",
        r"(?:what did|what does)\s+([A-Z][a-z]+(?:\s+[A-Z][a-z]+)?)\s+(?:do|say|decide|suggest|send)",
    ]

    for pattern in person_patterns:
        m = re.search(pattern, question)
        if m:
            person_name = m.group(1)
            # Avoid false positives on common words
            if person_name.lower() in ("the", "this", "that", "what", "when", "where",
                                        "how", "why", "which", "all", "any"):
                continue
            profile = person_intelligence(driver, project_id, person_name)
            if profile and not profile.get("error"):
                return _format_person_profile(profile)

    return None


def _format_person_profile(profile):
    """Format person profile as a readable answer."""
    name = profile.get("name", "?")
    role = profile.get("role", "")
    email = profile.get("email", "")
    count = profile.get("email_count", 0)

    parts = [f"**{name}**"]
    if role:
        parts[0] += f" — {role}"
    if email:
        parts.append(f"Email: {email}")
    parts.append(f"Involved in {count} email(s) in this project.\n")

    decisions = profile.get("decisions", [])
    if decisions:
        parts.append("**Decisions made:**")
        for d in decisions:
            parts.append(f"- {d}")

    tasks = profile.get("tasks", [])
    if tasks:
        parts.append("\n**Assigned action items:**")
        for t in tasks:
            task_str = t.get("task", "?")
            deadline = t.get("deadline", "")
            dl_str = f" (deadline: {deadline})" if deadline else ""
            parts.append(f"- {task_str}{dl_str}")

    emails = profile.get("recent_emails", [])
    if emails:
        parts.append(f"\n**Recent emails ({min(len(emails), 10)} shown):**")
        for e in emails[:10]:
            subj = e.get("subject", "?")
            date = (e.get("date") or "")[:10]
            parts.append(f"- [{date}] {subj}")

    return {
        "answer": "\n".join(parts),
        "sources": [],
        "history": [],
        "route": "person_intelligence",
    }


# ══════════════════════════════════════════════════════════════════════════════
#  ENHANCEMENT 6: COMMUNITY DETECTION / TOPIC CLUSTERING
# ══════════════════════════════════════════════════════════════════════════════

def detect_topic_clusters(driver, project_id: str) -> list[dict]:
    """
    Group emails into topic clusters based on shared entities
    (people, decisions, referenced docs) and thread connections.
    Uses simple label propagation via shared relationships.
    NOTE: This is a lightweight version that doesn't require GDS library.
    """
    try:
        with driver.session() as s:
            # Get emails with their connections
            results = s.run("""
                MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                OPTIONAL MATCH (e)-[:SENT_BY]->(p:Person)
                OPTIONAL MATCH (e)-[:THREAD_OF]->(root:Email)
                OPTIONAL MATCH (e)-[:REFERENCES]->(doc:ProjectDocument)
                RETURN e.id as id, e.subject as subject, e.date_time as date,
                       e.email_type as type, p.name as sender,
                       root.id as thread_root_id,
                       collect(DISTINCT doc.filename) as ref_docs
                ORDER BY e.date_time ASC
            """, pid=project_id).data()

        # Simple clustering: group by thread root, then by shared docs
        clusters = {}  # cluster_key → [emails]
        for email in results:
            # Primary clustering: by thread
            thread_id = email.get("thread_root_id") or email["id"]
            if thread_id not in clusters:
                clusters[thread_id] = {
                    "emails": [],
                    "subjects": set(),
                    "senders": set(),
                    "ref_docs": set(),
                }
            cluster = clusters[thread_id]
            cluster["emails"].append(email)
            cluster["subjects"].add(email.get("subject") or "")
            if email.get("sender"):
                cluster["senders"].add(email["sender"])
            for doc in (email.get("ref_docs") or []):
                cluster["ref_docs"].add(doc)

        # Format clusters
        output = []
        for cluster_id, data in clusters.items():
            # Generate a topic name from the most common subject
            subjects = list(data["subjects"])
            topic = subjects[0] if subjects else "Unknown Topic"
            # Clean up RE: prefix for topic name
            topic = re.sub(r'^(RE|FW|FWD)\s*:\s*', '', topic, flags=re.IGNORECASE).strip()

            output.append({
                "topic": topic,
                "email_count": len(data["emails"]),
                "senders": list(data["senders"]),
                "referenced_docs": list(data["ref_docs"]),
                "date_range": {
                    "first": (data["emails"][0].get("date") or "")[:10],
                    "last": (data["emails"][-1].get("date") or "")[:10],
                },
                "email_subjects": [e.get("subject", "") for e in data["emails"]],
            })

        # Sort by email count (largest clusters first)
        output.sort(key=lambda x: x["email_count"], reverse=True)
        return output

    except Exception as e:
        print(f"  [TopicClusters] Error: {e}")
        return []


# ══════════════════════════════════════════════════════════════════════════════
#  ENHANCEMENT 7: TEMPORAL QUERIES & PROJECT TIMELINE
# ══════════════════════════════════════════════════════════════════════════════

def project_timeline(driver, project_id: str,
                     start_date: str = None, end_date: str = None) -> list[dict]:
    """
    Build a chronological timeline of all project events:
    emails, decisions, action items, document uploads.
    """
    try:
        date_filter = ""
        params = {"pid": project_id}

        if start_date:
            date_filter += " AND e.date_time >= $start"
            params["start"] = start_date
        if end_date:
            date_filter += " AND e.date_time <= $end"
            params["end"] = end_date

        with driver.session() as s:
            # Get email events with their derived data
            events = s.run(f"""
                MATCH (e:Email)-[:BELONGS_TO]->(:Project {{id:$pid}})
                WHERE e.date_time IS NOT NULL {date_filter}
                OPTIONAL MATCH (e)-[:SENT_BY]->(p:Person)
                OPTIONAL MATCH (e)-[:CONTAINS_DECISION]->(d:Decision)
                OPTIONAL MATCH (e)-[:HAS_ACTION_ITEM]->(a:ActionItem)
                OPTIONAL MATCH (e)-[:RAISES_QUERY]->(q:Query)
                RETURN e.date_time as date,
                       e.subject as subject,
                       e.email_type as type,
                       p.name as sender,
                       collect(DISTINCT d.description) as decisions,
                       collect(DISTINCT a.task) as action_items,
                       collect(DISTINCT q.question) as queries
                ORDER BY e.date_time ASC
            """, **params).data()

            # Also get document upload events
            doc_events = s.run("""
                MATCH (d:ProjectDocument {project_id:$pid})
                WHERE d.added_at IS NOT NULL
                RETURN d.added_at as date, d.filename as filename,
                       d.doc_type as doc_type, d.version as version,
                       'document_upload' as event_type
                ORDER BY d.added_at ASC
            """, pid=project_id).data()

        # Merge and sort all events
        timeline = []
        for e in events:
            entry = {
                "date": (e.get("date") or "")[:19],
                "type": "email",
                "email_type": e.get("type", ""),
                "subject": e.get("subject", ""),
                "sender": e.get("sender", ""),
            }
            if e.get("decisions"):
                entry["decisions"] = e["decisions"]
            if e.get("action_items"):
                entry["action_items"] = e["action_items"]
            if e.get("queries"):
                entry["queries"] = e["queries"]
            timeline.append(entry)

        for d in doc_events:
            timeline.append({
                "date": (d.get("date") or "")[:19],
                "type": "document_upload",
                "filename": d.get("filename", ""),
                "doc_type": d.get("doc_type", ""),
                "version": d.get("version", ""),
            })

        # Sort by date
        timeline.sort(key=lambda x: x.get("date") or "")
        return timeline

    except Exception as e:
        print(f"  [Timeline] Error: {e}")
        return []


# ══════════════════════════════════════════════════════════════════════════════
#  ENHANCEMENT 8: PROVENANCE / REASONING PATHS
# ══════════════════════════════════════════════════════════════════════════════

def get_provenance_path(driver, project_id: str, email_id: str) -> dict:
    """
    Get the full reasoning path for an email source:
    Email → sent by Person → contains Decisions → references Documents
    → part of Thread → has Action Items
    """
    try:
        with driver.session() as s:
            result = s.run("""
                MATCH (e:Email {id:$eid, project_id:$pid})
                OPTIONAL MATCH (e)-[:SENT_BY]->(sender:Person)
                OPTIONAL MATCH (e)-[:CONTAINS_DECISION]->(d:Decision)
                OPTIONAL MATCH (e)-[:HAS_ACTION_ITEM]->(a:ActionItem)
                OPTIONAL MATCH (e)-[:RAISES_QUERY]->(q:Query)
                OPTIONAL MATCH (e)-[:REFERENCES]->(doc:ProjectDocument)
                OPTIONAL MATCH (e)-[:REPLY_TO]->(prev:Email)
                OPTIONAL MATCH (next:Email)-[:REPLY_TO]->(e)
                RETURN e.subject as subject, e.date_time as date,
                       sender.name as sender_name, sender.role as sender_role,
                       collect(DISTINCT d.description) as decisions,
                       collect(DISTINCT a.task) as action_items,
                       collect(DISTINCT q.question) as queries,
                       collect(DISTINCT doc.filename) as referenced_docs,
                       prev.subject as previous_email,
                       collect(DISTINCT next.subject) as follow_up_emails
            """, eid=email_id, pid=project_id).data()

            if result:
                return result[0]
            return {}
    except Exception as e:
        print(f"  [Provenance] Error: {e}")
        return {}


def enrich_sources_with_provenance(driver, project_id: str, sources: list) -> list:
    """
    Add provenance paths to citation sources so the frontend
    can show how the answer was derived.
    """
    for source in sources:
        email_id = source.get("id")
        if email_id and source.get("kind") == "email":
            prov = get_provenance_path(driver, project_id, email_id)
            if prov:
                source["provenance"] = {
                    "sender": prov.get("sender_name"),
                    "sender_role": prov.get("sender_role"),
                    "decisions": prov.get("decisions", []),
                    "action_items": prov.get("action_items", []),
                    "referenced_docs": prov.get("referenced_docs", []),
                    "previous_email": prov.get("previous_email"),
                    "follow_ups": prov.get("follow_up_emails", []),
                }
    return sources


# ══════════════════════════════════════════════════════════════════════════════
#  ENHANCEMENT 9: CONTRADICTION DETECTION
# ══════════════════════════════════════════════════════════════════════════════

def detect_contradictions(driver, project_id: str) -> list[dict]:
    """
    Find potential contradictions:
    - Multiple decisions on the same topic from different emails
    - Action items that conflict with decisions
    - Spec changes that supersede earlier versions
    """
    contradictions = []
    try:
        with driver.session() as s:
            # Find decisions with similar descriptions from different emails
            results = s.run("""
                MATCH (e1:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                MATCH (e1)-[:CONTAINS_DECISION]->(d1:Decision)
                MATCH (e2:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                MATCH (e2)-[:CONTAINS_DECISION]->(d2:Decision)
                WHERE e1.id <> e2.id
                  AND e1.date_time < e2.date_time
                  AND d1.id <> d2.id
                  AND d1.description IS NOT NULL
                  AND d2.description IS NOT NULL
                // Simple keyword overlap check
                WITH e1, e2, d1, d2,
                     [w IN split(toLower(d1.description), ' ')
                      WHERE size(w) > 3] as words1,
                     [w IN split(toLower(d2.description), ' ')
                      WHERE size(w) > 3] as words2
                WITH e1, e2, d1, d2, words1, words2,
                     [w IN words1 WHERE w IN words2] as common
                WHERE size(common) >= 3
                RETURN d1.description as earlier_decision,
                       e1.subject as earlier_email,
                       e1.date_time as earlier_date,
                       d2.description as later_decision,
                       e2.subject as later_email,
                       e2.date_time as later_date,
                       common as shared_keywords
                ORDER BY e1.date_time ASC
                LIMIT 20
            """, pid=project_id).data()

            for r in results:
                contradictions.append({
                    "type": "potential_decision_update",
                    "earlier": {
                        "decision": r.get("earlier_decision"),
                        "email": r.get("earlier_email"),
                        "date": (r.get("earlier_date") or "")[:10],
                    },
                    "later": {
                        "decision": r.get("later_decision"),
                        "email": r.get("later_email"),
                        "date": (r.get("later_date") or "")[:10],
                    },
                    "shared_keywords": r.get("shared_keywords", []),
                })

    except Exception as e:
        print(f"  [Contradictions] Error: {e}")

    return contradictions


# ══════════════════════════════════════════════════════════════════════════════
#  ENHANCEMENT 10: GRAPH VISUALIZATION DATA
# ══════════════════════════════════════════════════════════════════════════════

def graph_visualization_data(driver, project_id: str,
                             max_nodes: int = 100) -> dict:
    """
    Return nodes and edges for visual graph exploration.
    Frontend can render this with D3.js, vis.js, or similar.
    """
    nodes = []
    edges = []

    try:
        with driver.session() as s:
            # Get Email nodes
            email_results = s.run("""
                MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                RETURN e.id as id, 'Email' as label,
                       e.subject as name, e.date_time as date,
                       e.email_type as type
                ORDER BY e.date_time DESC
                LIMIT $limit
            """, pid=project_id, limit=max_nodes).data()
            for e in email_results:
                nodes.append({
                    "id": e["id"], "label": "Email",
                    "name": (e.get("name") or "")[:60],
                    "date": (e.get("date") or "")[:10],
                    "type": e.get("type", ""),
                })

            # Get Person nodes
            person_results = s.run("""
                MATCH (p:Person)-[:MENTIONED_IN|SENT_BY]-(e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                WITH p, count(DISTINCT e) as mentions
                RETURN DISTINCT p.id as id, 'Person' as label,
                       p.name as name, p.email as email,
                       p.role as role, mentions
                ORDER BY mentions DESC LIMIT 30
            """, pid=project_id).data()
            for p in person_results:
                nodes.append({
                    "id": p["id"], "label": "Person",
                    "name": p.get("name", "?"),
                    "email": p.get("email", ""),
                    "role": p.get("role", ""),
                    "mentions": p.get("mentions", 0),
                })

            # Get Decision nodes
            dec_results = s.run("""
                MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                MATCH (e)-[:CONTAINS_DECISION]->(d:Decision)
                RETURN d.id as id, 'Decision' as label,
                       d.description as name, d.made_by as made_by
                LIMIT 30
            """, pid=project_id).data()
            for d in dec_results:
                nodes.append({
                    "id": d["id"], "label": "Decision",
                    "name": (d.get("name") or "")[:80],
                    "made_by": d.get("made_by", ""),
                })

            # Get ProjectDocument nodes
            doc_results = s.run("""
                MATCH (d:ProjectDocument {project_id:$pid})
                RETURN d.id as id, 'ProjectDocument' as label,
                       d.filename as name, d.doc_type as doc_type
                LIMIT 20
            """, pid=project_id).data()
            for d in doc_results:
                nodes.append({
                    "id": d["id"], "label": "ProjectDocument",
                    "name": d.get("name", "?"),
                    "doc_type": d.get("doc_type", ""),
                })

            # Get all relationships between these nodes
            node_ids = {n["id"] for n in nodes}
            rel_results = s.run("""
                MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                OPTIONAL MATCH (e)-[r]->(target)
                WHERE type(r) IN ['SENT_BY', 'CONTAINS_DECISION', 'HAS_ACTION_ITEM',
                                   'RAISES_QUERY', 'REFERENCES', 'REPLY_TO', 'THREAD_OF',
                                   'HAS_ATTACHMENT']
                RETURN e.id as source, target.id as target, type(r) as relationship
            """, pid=project_id).data()
            for r in rel_results:
                if r.get("source") in node_ids and r.get("target") in node_ids:
                    edges.append({
                        "source": r["source"],
                        "target": r["target"],
                        "relationship": r.get("relationship", ""),
                    })

    except Exception as e:
        print(f"  [GraphViz] Error: {e}")

    return {
        "nodes": nodes,
        "edges": edges,
        "node_count": len(nodes),
        "edge_count": len(edges),
    }


# ══════════════════════════════════════════════════════════════════════════════
#  ENHANCEMENT 11: SMART AUTO-LINKING DURING UPLOAD
# ══════════════════════════════════════════════════════════════════════════════

def auto_link_new_content(driver, project_id: str):
    """
    Run after new content is added to a project.
    Creates all cross-reference links:
    1. Email ↔ Document REFERENCES
    2. Email thread REPLY_TO links
    3. Person consolidation (merge similar names)
    """
    print(f"  [AutoLink] Running auto-linking for project {project_id[:8]}...")

    ref_count = link_emails_to_documents(driver, project_id)
    thread_count = link_email_threads(driver, project_id)
    merge_count = _merge_similar_persons(driver, project_id)

    print(f"  [AutoLink] Done: {ref_count} references, "
          f"{thread_count} thread links, {merge_count} person merges")

    return {
        "references_created": ref_count,
        "thread_links_created": thread_count,
        "persons_merged": merge_count,
    }


def _merge_similar_persons(driver, project_id: str) -> int:
    """
    Merge Person nodes that likely refer to the same person.
    E.g., "Narasimha" and "Narasimha V" → keep one, merge relationships.
    """
    count = 0
    try:
        with driver.session() as s:
            # Get all persons in this project
            persons = s.run("""
                MATCH (p:Person)-[:MENTIONED_IN|SENT_BY]-(e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                WITH p, count(DISTINCT e) as mentions
                RETURN p.id as id, p.name as name, p.email as email, mentions
                ORDER BY mentions DESC
            """, pid=project_id).data()

            # Find pairs where one name contains the other
            merged = set()
            for i, p1 in enumerate(persons):
                if p1["id"] in merged:
                    continue
                name1 = (p1.get("name") or "").lower().strip()
                if not name1:
                    continue

                for p2 in persons[i + 1:]:
                    if p2["id"] in merged:
                        continue
                    name2 = (p2.get("name") or "").lower().strip()
                    if not name2:
                        continue

                    # Check if names are similar (one contains the other)
                    if name1 in name2 or name2 in name1:
                        # Keep the one with more mentions
                        keep_id = p1["id"]
                        drop_id = p2["id"]

                        # Transfer relationships from drop to keep
                        try:
                            s.run("""
                                MATCH (drop:Person {id:$drop_id})<-[r:SENT_BY]-(e:Email)
                                MATCH (keep:Person {id:$keep_id})
                                MERGE (e)-[:SENT_BY]->(keep)
                                DELETE r
                            """, drop_id=drop_id, keep_id=keep_id)

                            s.run("""
                                MATCH (drop:Person {id:$drop_id})<-[r:MENTIONED_IN]-(e:Email)
                                MATCH (keep:Person {id:$keep_id})
                                MERGE (e)-[:MENTIONED_IN]->(keep)
                                DELETE r
                            """, drop_id=drop_id, keep_id=keep_id)

                            # Delete the duplicate
                            s.run("MATCH (p:Person {id:$id}) DETACH DELETE p",
                                  id=drop_id)

                            merged.add(drop_id)
                            count += 1
                        except Exception:
                            pass

    except Exception as e:
        print(f"  [PersonMerge] Error: {e}")

    return count


# ══════════════════════════════════════════════════════════════════════════════
#  MAIN INTEGRATION CLASS
# ══════════════════════════════════════════════════════════════════════════════

class GraphEnhancements:
    """
    Wrapper class that integrates all enhancements.
    Usage:
        enhancements = GraphEnhancements(driver, llm, vstore)
        result = enhancements.smart_chat(project_id, question, history)
    """

    def __init__(self, driver, llm=None, vstore=None):
        self.driver = driver
        self.llm = llm
        self.vstore = vstore

    # ── Smart Chat Router ──────────────────────────────────────────────
    def smart_route(self, project_id: str, question: str) -> Optional[dict]:
        """
        Try to answer the question without the LLM.
        Returns a result dict if successful, None if LLM is needed.

        Priority:
        1. Text2Cypher (structural queries) → instant
        2. Person intelligence (person-centric queries) → instant
        """
        # Try Text2Cypher first (instant, no LLM)
        result = text2cypher_route(self.driver, project_id, question)
        if result:
            print(f"  [SmartRoute] Text2Cypher handled: {question[:60]}")
            return result

        # Try person intelligence
        result = enhanced_people_query(self.driver, project_id, question)
        if result:
            print(f"  [SmartRoute] Person query handled: {question[:60]}")
            return result

        return None

    # ── Enhanced Retrieval ─────────────────────────────────────────────
    def enhanced_retrieve(self, project_id: str, question: str,
                          k: int = 8) -> list[dict]:
        """
        Keyword-aware hybrid retrieval:
        1. Detect search scope from keywords (email/feedback/scope/etc.)
        2. Filter vector search to only relevant content type
        3. Graph-expand the results for connected context
        Falls back to plain vector search if graph expansion fails.
        """
        scope = detect_search_scope(question)
        print(f"  [SmartRetrieval] Scope: {scope['scope']}"
              + (f" doc_types={scope['doc_types']}" if scope['doc_types'] else ""))

        if not self.vstore:
            return []

        # ── Scoped vector search ──────────────────────────────────
        if scope["scope"] == "email_only":
            # Search only email body chunks
            seed_chunks = self.vstore.search(
                project_id, question, k=k,
                include_emails=True, include_attachments=False
            )
        elif scope["scope"] == "project_doc":
            # Search only project doc chunks with filename filter
            seed_chunks = self._filtered_project_doc_search(
                project_id, question, k=k,
                filename_patterns=scope["filename_patterns"]
            )
        elif scope["scope"] == "attachment_only":
            # Search only attachment chunks (not project docs)
            seed_chunks = self.vstore.search(
                project_id, question, k=k,
                include_emails=False, include_attachments=True
            )
            # Filter out project_doc modality
            seed_chunks = [c for c in seed_chunks
                          if c.get("modality") != "project_doc"
                          and c.get("modality") != "project_doc_image"]
        else:
            # Search everything
            seed_chunks = self.vstore.search(project_id, question, k=k)

        if not seed_chunks:
            # Fallback: if scoped search found nothing, search everything
            if scope["scope"] != "all":
                print(f"  [SmartRetrieval] Scoped search empty, falling back to all")
                seed_chunks = self.vstore.search(project_id, question, k=k)

        if not seed_chunks:
            return []

        # ── Graph expansion ───────────────────────────────────────
        return hybrid_retrieve(
            self.driver, self.vstore, project_id, question,
            k=k, seed_chunks=seed_chunks
        )

    def _filtered_project_doc_search(self, project_id: str, question: str,
                                      k: int = 8,
                                      filename_patterns: list = None) -> list:
        """Search only project doc chunks, optionally filtered by filename patterns."""
        try:
            qvec = self.vstore.embedder.embed_one(question)
            if not qvec or all(v == 0 for v in qvec):
                return []

            tbl = self.vstore.db.open_table(self.vstore.ATT_TABLE)

            # Build WHERE clause — project_doc modality + filename filter
            where = f"project_id = '{project_id}' AND modality = 'project_doc'"
            if filename_patterns:
                pattern_clauses = []
                for p in filename_patterns:
                    safe_p = p.replace("'", "''").lower()
                    pattern_clauses.append(f"LOWER(filename) LIKE '%{safe_p}%'")
                if pattern_clauses:
                    where += f" AND ({' OR '.join(pattern_clauses)})"

            hits = (tbl.search(qvec)
                       .where(where)
                       .limit(k)
                       .to_list())

            for r in hits:
                r["_score"] = 1.0 / (1.0 + float(r.get("_distance", 0)))
                r["_source"] = self.vstore.ATT_TABLE

            return hits
        except Exception as e:
            print(f"  [SmartRetrieval] Filtered search error: {e}")
            return []

    # ── Post-generation enrichment ─────────────────────────────────────
    def enrich_response(self, project_id: str, result: dict) -> dict:
        """Add provenance paths to sources after LLM generates the answer."""
        sources = result.get("sources", [])
        if sources:
            result["sources"] = enrich_sources_with_provenance(
                self.driver, project_id, sources
            )
        return result

    # ── Post-ingestion linking ─────────────────────────────────────────
    def post_ingestion_link(self, project_id: str) -> dict:
        """Run after KG generation to create cross-references."""
        return auto_link_new_content(self.driver, project_id)

    # ── API helpers ────────────────────────────────────────────────────
    def get_timeline(self, project_id: str,
                     start_date: str = None, end_date: str = None) -> list:
        return project_timeline(self.driver, project_id, start_date, end_date)

    def get_topics(self, project_id: str) -> list:
        return detect_topic_clusters(self.driver, project_id)

    def get_contradictions(self, project_id: str) -> list:
        return detect_contradictions(self.driver, project_id)

    def get_graph_data(self, project_id: str, max_nodes: int = 100) -> dict:
        return graph_visualization_data(self.driver, project_id, max_nodes)

    def get_person_profile(self, project_id: str, name: str) -> dict:
        return person_intelligence(self.driver, project_id, name)
