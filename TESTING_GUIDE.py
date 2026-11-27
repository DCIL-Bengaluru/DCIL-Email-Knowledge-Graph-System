# Graph Enhancements — Testing Guide
# ====================================
# Step-by-step instructions to test all 11 improvements.
# Run these AFTER deploying the new files and restarting the backend.

# ══════════════════════════════════════════════════════════════
# STEP 0: DEPLOY FILES
# ══════════════════════════════════════════════════════════════
#
# Copy these 4 files to the backend server:
#   1. graph_enhancements.py  → same directory as graph_builder.py
#   2. neo4j_setup.py         → same directory as graph_builder.py
#   3. graph_builder.py       → replace existing
#   4. main.py                → replace existing
#
# Then run the migration script ONCE:
#   cd /home/dcil/Desktop/Nitesh/VLM/phase1_dcil_mailkg/New\ Approach/files\ \(17\)
#   conda activate dcil-mail
#   python neo4j_setup.py
#
# Then restart the backend:
#   python main.py
#
# Check the startup log for:
#   [Enhancements]     ✅  GraphEnhancements loaded (11 features)

# ══════════════════════════════════════════════════════════════
# STEP 1: TEST TEXT2CYPHER (Enhancement 1)
# ══════════════════════════════════════════════════════════════
#
# These questions should be answered INSTANTLY (under 2 seconds)
# without touching the LLM. Check server logs for:
#   [SmartRoute] Text2Cypher handled: ...
#
# Test via Swagger: POST /projects/{pid}/chat
#
# Questions to test:
#   "How many emails are in this project?"
#   "How many documents are in this project?"
#   "List all decisions"
#   "List all action items"
#   "List all people in this project"
#   "Who sent the most emails?"
#   "Project summary"
#   "List all project documents"
#   "How many decisions have been made?"
#
# Expected: Instant response, "route": "text2cypher" in the response
# The response should have structured data (counts, lists, tables)

# ══════════════════════════════════════════════════════════════
# STEP 2: TEST CROSS-DOC REFERENCES (Enhancement 2)
# ══════════════════════════════════════════════════════════════
#
# The migration script (neo4j_setup.py) already created these.
# Verify in Neo4j Browser (http://localhost:7474):
#
#   MATCH (e:Email)-[r:REFERENCES]->(d:ProjectDocument)
#   WHERE e.project_id = '<your_pid>'
#   RETURN e.subject, d.filename LIMIT 20
#
# You should see emails linked to the documents they mention.
# Example: "RE: INES_Submission Feedback" → REFERENCES → "Format_Specification.pdf"

# ══════════════════════════════════════════════════════════════
# STEP 3: TEST EMAIL THREADS (Enhancement 3)
# ══════════════════════════════════════════════════════════════
#
# Verify in Neo4j Browser:
#
#   MATCH (e:Email)-[r:REPLY_TO]->(prev:Email)
#   WHERE e.project_id = '<your_pid>'
#   RETURN e.subject, e.date_time, prev.subject, prev.date_time LIMIT 20
#
# Also check THREAD_OF:
#
#   MATCH (e:Email)-[r:THREAD_OF]->(root:Email)
#   WHERE e.project_id = '<your_pid>'
#   RETURN e.subject, root.subject LIMIT 20
#
# You should see reply chains between emails with the same subject.

# ══════════════════════════════════════════════════════════════
# STEP 4: TEST HYBRID RETRIEVAL (Enhancement 4)
# ══════════════════════════════════════════════════════════════
#
# Ask a question that requires cross-document context:
#   POST /projects/{pid}/chat
#   "What feedback was given about the format specification?"
#
# Check server logs for:
#   [HybridRetrieval] Graph expansion...
#
# The answer should now reference BOTH the feedback email AND
# the specification document, showing how they connect.
# Compare with the old answers — they should be more complete.

# ══════════════════════════════════════════════════════════════
# STEP 5: TEST PERSON INTELLIGENCE (Enhancement 5)
# ══════════════════════════════════════════════════════════════
#
# Via Chat:
#   "Tell me about Narasimha"
#   "What has Narasimha been responsible for?"
#
# Check logs for: [SmartRoute] Person query handled: ...
# The response should show their profile: emails, decisions, action items.
#
# Via API directly:
#   GET /projects/{pid}/person/Narasimha
#
# This returns the raw profile data.

# ══════════════════════════════════════════════════════════════
# STEP 6: TEST TOPIC CLUSTERS (Enhancement 6)
# ══════════════════════════════════════════════════════════════
#
# API: GET /projects/{pid}/topics
#
# Expected response: Array of topic clusters, each with:
#   - topic name
#   - email count
#   - senders involved
#   - referenced documents
#   - date range
#
# Verify that related emails are grouped together.

# ══════════════════════════════════════════════════════════════
# STEP 7: TEST TIMELINE (Enhancement 7)
# ══════════════════════════════════════════════════════════════
#
# API: GET /projects/{pid}/timeline
# With date filter: GET /projects/{pid}/timeline?start_date=2026-03-01&end_date=2026-04-30
#
# Expected: Chronological list of events (emails, decisions,
# document uploads) with dates, senders, and content summaries.

# ══════════════════════════════════════════════════════════════
# STEP 8: TEST PROVENANCE (Enhancement 8)
# ══════════════════════════════════════════════════════════════
#
# Ask any question via chat:
#   "What were the key decisions in the submission feedback?"
#
# Check the "sources" array in the response — each source
# should now have a "provenance" object with:
#   - sender name and role
#   - decisions in that email
#   - action items
#   - referenced documents
#   - previous email in thread
#   - follow-up emails

# ══════════════════════════════════════════════════════════════
# STEP 9: TEST CONTRADICTION DETECTION (Enhancement 9)
# ══════════════════════════════════════════════════════════════
#
# API: GET /projects/{pid}/contradictions
#
# Returns pairs of decisions that overlap in topic but come from
# different emails/dates. These are "potential" contradictions —
# the user decides if they're actual conflicts.

# ══════════════════════════════════════════════════════════════
# STEP 10: TEST GRAPH VISUALIZATION (Enhancement 10)
# ══════════════════════════════════════════════════════════════
#
# API: GET /projects/{pid}/graph
# Optional: GET /projects/{pid}/graph?max_nodes=50
#
# Returns: { nodes: [...], edges: [...] }
# Each node has: id, label (Email/Person/Decision/ProjectDocument), name
# Each edge has: source, target, relationship type
#
# Frontend can render this with D3.js, vis.js, or sigma.js
# to create an interactive graph visualization.

# ══════════════════════════════════════════════════════════════
# STEP 11: TEST AUTO-LINKING (Enhancement 11)
# ══════════════════════════════════════════════════════════════
#
# Auto-linking runs automatically after KG generation.
# Check server logs after creating a new project for:
#   [AutoLink] Running auto-linking for project ...
#   [CrossDoc] Created X REFERENCES link(s)
#   [Threads] Created X REPLY_TO link(s)
#   [PersonMerge] ...
#
# To manually trigger re-linking:
#   POST /projects/{pid}/relink
#
# Response: { ok: true, references_created: X, thread_links_created: Y, persons_merged: Z }

# ══════════════════════════════════════════════════════════════
# FULL API REFERENCE (New Endpoints)
# ══════════════════════════════════════════════════════════════
#
# GET  /projects/{pid}/timeline              → Project timeline
# GET  /projects/{pid}/timeline?start_date=2026-03-01&end_date=2026-04-30
# GET  /projects/{pid}/topics                → Topic clusters
# GET  /projects/{pid}/contradictions        → Potential contradictions
# GET  /projects/{pid}/graph                 → Graph visualization data
# GET  /projects/{pid}/graph?max_nodes=50
# GET  /projects/{pid}/person/{name}         → Person profile
# POST /projects/{pid}/relink               → Manual re-linking
#
# All existing endpoints remain unchanged:
# POST /projects/create-with-upload          → Create + upload
# GET  /projects                             → List projects
# GET  /projects/{pid}/files                 → File tree
# POST /projects/{pid}/chat                  → Chat (now with smart routing)
# DELETE /projects/{pid}/project-doc/{id}    → Delete document
# DELETE /projects/{pid}/email/{id}          → Delete email
# DELETE /projects/{pid}/attachment/{id}     → Delete attachment
