"""
DCIL Mail KG — CUNETA Image Retrieval Diagnostic
=================================================
Run this on the Ubuntu server where the backend runs.
It checks:
  1. Is the Format Specification PDF ingested as a project document?
  2. Were its images extracted and described by the VLM?
  3. What do the image chunk texts look like in LanceDB?
  4. Does a vector search for "CUNETA" find anything?

Usage:
  python check_cuneta.py                    # auto-detect project
  python check_cuneta.py <project_id>       # specify project
"""

import sqlite3
import sys
import os
from pathlib import Path

# ── Config (match your main.py settings) ──────────────────────
DB_PATH    = Path("kg_local.db")
LANCE_PATH = Path("./lance_db")
OLLAMA_URL = "http://localhost:11434"
EMBED_MODEL = "nomic-embed-text"

# ══════════════════════════════════════════════════════════════
#  STEP 1: Check SQLite for project documents
# ══════════════════════════════════════════════════════════════

def check_sqlite(project_id=None):
    if not DB_PATH.exists():
        print(f"  ERROR: Database not found at {DB_PATH}")
        print(f"  Make sure you're running this from the same directory as main.py")
        return None

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row

    # If no project_id given, list all projects
    if not project_id:
        rows = conn.execute("SELECT id, name FROM projects").fetchall()
        if not rows:
            print("  No projects found in database.")
            conn.close()
            return None
        print("\n  Available projects:")
        for r in rows:
            print(f"    {r['id']}  —  {r['name']}")
        if len(rows) == 1:
            project_id = rows[0]['id']
            print(f"\n  Auto-selected: {project_id}")
        else:
            print("\n  Re-run with: python check_cuneta.py <project_id>")
            conn.close()
            return None

    print(f"\n{'='*70}")
    print(f"  PROJECT: {project_id}")
    print(f"{'='*70}")

    # ── 1a. Check project_documents table ─────────────────────
    print(f"\n── 1. Project Documents ──────────────────────────────")
    docs = conn.execute(
        "SELECT id, filename, file_size, extraction_status, "
        "       LENGTH(extracted_text) as text_len "
        "FROM project_documents WHERE project_id=?",
        (project_id,)
    ).fetchall()

    if not docs:
        print("  *** NO project documents found! ***")
        print("  The Format Specification PDF needs to be uploaded as a project document.")
        print("  Upload it via the UI or ingest endpoint, then re-generate KG.")
        conn.close()
        return project_id
    
    for d in docs:
        is_format_spec = 'format' in (d['filename'] or '').lower() or 'ines' in (d['filename'] or '').lower()
        marker = " <<<< FORMAT SPEC" if is_format_spec else ""
        print(f"  {d['filename']}")
        print(f"    id: {d['id']}")
        print(f"    status: {d['extraction_status']}, size: {d['file_size'] or 0} bytes, "
              f"text: {d['text_len'] or 0} chars{marker}")

    # ── 1b. Check project_doc_images table ────────────────────
    print(f"\n── 2. Project Document Images ────────────────────────")
    images = conn.execute(
        "SELECT pdi.id, pdi.project_doc_id, pdi.page_num, pdi.image_index, "
        "       pdi.width, pdi.height, pdi.caption, "
        "       SUBSTR(pdi.description, 1, 200) as desc_preview, "
        "       pdi.extraction_status, pd.filename "
        "FROM project_doc_images pdi "
        "JOIN project_documents pd ON pd.id = pdi.project_doc_id "
        "WHERE pdi.project_id=? "
        "ORDER BY pd.filename, pdi.page_num, pdi.image_index",
        (project_id,)
    ).fetchall()

    if not images:
        print("  *** NO project document images found! ***")
        print("  Either the PDF has no extractable images, or KG generation")
        print("  hasn't run (or hasn't reached the image extraction phase).")
        conn.close()
        return project_id

    cuneta_found = False
    for img in images:
        caption = img['caption'] or '(no caption)'
        desc = img['desc_preview'] or '(no description)'
        has_cuneta = 'cuneta' in (caption + desc).lower()
        has_ditch = 'ditch' in (caption + desc).lower()
        marker = ""
        if has_cuneta:
            marker = " <<<< CUNETA MATCH!"
            cuneta_found = True
        elif has_ditch:
            marker = " << ditch-related"

        print(f"\n  Page {img['page_num']}, Image {img['image_index']} "
              f"({img['width']}x{img['height']}) [{img['extraction_status']}]{marker}")
        print(f"    Source: {img['filename']}")
        print(f"    Caption: {caption[:100]}")
        print(f"    Description: {desc[:200]}")

    if not cuneta_found:
        print(f"\n  *** WARNING: No image descriptions contain 'CUNETA' ***")
        print(f"  The VLM may not have recognized the ditch profile diagrams.")
        print(f"  Check if Page 5 images from the Format Spec are present above.")

    # ── 1c. Check for Format Spec page 5 specifically ─────────
    print(f"\n── 3. Format Spec Page 5 Check (CUNETA diagrams) ────")
    page5 = conn.execute(
        "SELECT pdi.id, pdi.page_num, pdi.caption, pdi.description, "
        "       pdi.extraction_status, pd.filename "
        "FROM project_doc_images pdi "
        "JOIN project_documents pd ON pd.id = pdi.project_doc_id "
        "WHERE pdi.project_id=? "
        "  AND (pd.filename LIKE '%Format%' OR pd.filename LIKE '%INES%') "
        "  AND pdi.page_num IN (5, 6, 7) "  # PDF page 5 might be doc page 5,6,7
        "ORDER BY pdi.page_num, pdi.image_index",
        (project_id,)
    ).fetchall()

    if not page5:
        print("  *** No images from Format Spec pages 5-7 found! ***")
        print("  The CUNETA diagrams (triangular, trapezoidal, hondonada)")
        print("  are on page 5 of the spec. They may not have been extracted.")
        print("")
        print("  Possible causes:")
        print("    a) PDF image extraction missed the schematic diagrams")
        print("    b) The diagrams are too small and got filtered out")
        print("    c) The Format Spec PDF wasn't ingested at all")
    else:
        for p in page5:
            desc = (p['description'] or '(none)')[:300]
            print(f"  Page {p['page_num']}: {p['caption'] or '(no caption)'}")
            print(f"    Status: {p['extraction_status']}")
            print(f"    Description: {desc}")

    conn.close()
    return project_id


# ══════════════════════════════════════════════════════════════
#  STEP 2: Check LanceDB for vector chunks
# ══════════════════════════════════════════════════════════════

def check_lancedb(project_id):
    print(f"\n── 4. LanceDB Vector Chunks ──────────────────────────")
    
    if not LANCE_PATH.exists():
        print(f"  ERROR: LanceDB not found at {LANCE_PATH}")
        return

    try:
        import lancedb
        db = lancedb.connect(str(LANCE_PATH))
        tables = db.table_names()
        print(f"  Tables: {tables}")

        # Check attachment chunks table (where images are stored)
        att_table_name = None
        for t in tables:
            if 'att' in t.lower() or 'attachment' in t.lower():
                att_table_name = t
                break

        if not att_table_name:
            print("  WARNING: No attachment table found in LanceDB")
            print(f"  Available tables: {tables}")
            # Try first table
            if tables:
                att_table_name = tables[0]
                print(f"  Trying: {att_table_name}")
            else:
                return

        tbl = db.open_table(att_table_name)
        
        # Count project doc image chunks
        try:
            all_rows = tbl.search() \
                .where(f"project_id = '{project_id}'") \
                .limit(1000) \
                .to_list()
            
            modality_counts = {}
            for r in all_rows:
                mod = r.get('modality', 'unknown')
                modality_counts[mod] = modality_counts.get(mod, 0) + 1
            
            print(f"\n  Chunk counts by modality for this project:")
            for mod, count in sorted(modality_counts.items()):
                print(f"    {mod}: {count}")

        except Exception as e:
            print(f"  Could not count chunks: {e}")

        # Search for CUNETA-related chunks
        print(f"\n── 5. Vector Search Test: 'CUNETA marking' ─────────")
        try:
            import requests
            # Get embedding for the query
            r = requests.post(
                f"{OLLAMA_URL}/api/embed",
                json={"model": EMBED_MODEL, "input": "Show me images marking of CUNETA"},
                timeout=30
            )
            if not r.ok:
                # Try alternative endpoint
                r = requests.post(
                    f"{OLLAMA_URL}/api/embeddings",
                    json={"model": EMBED_MODEL, "prompt": "Show me images marking of CUNETA"},
                    timeout=30
                )
            
            if r.ok:
                data = r.json()
                # Handle both response formats
                qvec = data.get("embeddings", [None])[0] or data.get("embedding")
                
                if qvec:
                    results = tbl.search(qvec) \
                        .where(f"project_id = '{project_id}'") \
                        .limit(10) \
                        .to_list()

                    if results:
                        print(f"  Top {len(results)} results:")
                        for i, r in enumerate(results):
                            dist = r.get('_distance', '?')
                            mod = r.get('modality', '?')
                            fn = r.get('filename', '?')
                            page = r.get('page_num', '?')
                            chunk = (r.get('chunk_text', '') or '')[:150]
                            
                            is_relevant = any(w in chunk.lower() for w in 
                                ['cuneta', 'ditch', 'environment layer'])
                            marker = " <<<" if is_relevant else ""
                            
                            print(f"\n  [{i+1}] dist={dist:.4f} | {mod} | {fn} | page={page}{marker}")
                            print(f"      {chunk}...")
                    else:
                        print("  No results found!")
                else:
                    print("  Could not get embedding vector from Ollama")
            else:
                print(f"  Ollama embed failed: {r.status_code} {r.text[:200]}")

        except requests.ConnectionError:
            print("  Ollama not reachable — skipping vector search test")
        except Exception as e:
            print(f"  Vector search test failed: {e}")

    except ImportError:
        print("  lancedb not installed — skipping vector checks")
        print("  Run: pip install lancedb")
    except Exception as e:
        print(f"  LanceDB error: {e}")


# ══════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════

if __name__ == "__main__":
    print("\n" + "="*70)
    print("  DCIL Mail KG — CUNETA Image Retrieval Diagnostic")
    print("="*70)

    pid = sys.argv[1] if len(sys.argv) > 1 else None
    pid = check_sqlite(pid)
    
    if pid:
        check_lancedb(pid)

    print(f"\n{'='*70}")
    print("  Done. Check the output above for <<<< markers and *** warnings ***")
    print("="*70 + "\n")
