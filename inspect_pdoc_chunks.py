#!/usr/bin/env python3
"""
Show the full chunk_text of every project_doc chunk for a project.
Lets us see what the model actually sees when answering questions
about the spec — and find where 'PLA' is coming from in place of
'PLAT'.

Usage:
    python inspect_pdoc_chunks.py <project_id>
"""
import sys
import re

PROJECT_ID = sys.argv[1] if len(sys.argv) > 1 else None
if not PROJECT_ID:
    print("Usage: python inspect_pdoc_chunks.py <project_id>")
    sys.exit(1)

from vector_store import VectorStore
vs = VectorStore()

PDOC_RE = re.compile(r"^project_doc_[0-9a-f]+_")

for tname in vs._list_table_names():
    tbl = vs.db.open_table(tname)
    try:
        arrow = tbl.to_arrow()
    except AttributeError:
        import pandas as pd
        arrow = tbl.to_pandas()

    cols = arrow.column_names if hasattr(arrow, "column_names") else list(arrow.columns)
    if "project_id" not in cols:
        continue

    pid_col   = arrow.column("project_id").to_pylist() if hasattr(arrow, "column") else arrow["project_id"].tolist()
    fn_col    = arrow.column("filename").to_pylist()   if hasattr(arrow, "column") else arrow["filename"].tolist()
    text_col  = arrow.column("chunk_text").to_pylist() if hasattr(arrow, "column") else arrow["chunk_text"].tolist()
    cidx_col  = arrow.column("chunk_index").to_pylist() if hasattr(arrow, "column") else arrow["chunk_index"].tolist()

    rows = []
    for i, p in enumerate(pid_col):
        if p == PROJECT_ID:
            fn = fn_col[i] or ""
            if PDOC_RE.match(fn):
                rows.append({
                    "filename": fn,
                    "chunk_index": cidx_col[i],
                    "chunk_text": text_col[i] or "",
                })

    # Group by filename
    by_file = {}
    for r in rows:
        by_file.setdefault(r["filename"], []).append(r)

    for fn, chunks in by_file.items():
        print("=" * 78)
        print(f"FILE: {fn}")
        print("=" * 78)
        for c in sorted(chunks, key=lambda x: x["chunk_index"]):
            text = c["chunk_text"]
            print(f"\n--- chunk[{c['chunk_index']}]  ({len(text)} chars) ---")
            print(text)
            print()

            # Highlight if PLAT or PLA appears
            if "PLAT" in text or "PLA" in text or "CAL" in text or "EJE" in text:
                print("    >>> contains code keywords")
                # Show every line that mentions a code
                for line_no, line in enumerate(text.split("\n")):
                    if any(c in line for c in ("PLAT", "PLA", "CAL", "EJE", "RAM", "MED")):
                        print(f"        L{line_no}: {line!r}")
