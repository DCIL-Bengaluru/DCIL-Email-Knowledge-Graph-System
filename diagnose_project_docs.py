#!/usr/bin/env python3
"""
Diagnostic v2: inspects project-doc chunks in LanceDB without pandas.

Uses raw lance scan + Python filters, so it works regardless of what
extra packages are or aren't installed in the env.
"""
import sys, re

PROJECT_ID = sys.argv[1] if len(sys.argv) > 1 else "562e590b-c863-46ad-b4f0-5705becfd096"

print(f"Inspecting LanceDB for project {PROJECT_ID}")
print("=" * 72)

import lancedb
db = lancedb.connect("lance_db")

PDOC_RE = re.compile(r"^project_doc_[0-9a-f]+_")
IMG_RE  = re.compile(r"^image_p\d+_[0-9a-f]+\.png$")

for name in db.list_tables():
    print(f"\n{'━' * 72}")
    print(f"Table: {name}")
    tbl = db.open_table(name)
    print(f"  Total rows (all projects): {tbl.count_rows()}")

    # Raw scan with project_id filter — pyarrow output, iterate without pandas
    arrow = tbl.to_arrow()
    cols = arrow.column_names

    # Iterate row by row using arrow column references
    pid_col      = arrow.column('project_id').to_pylist()
    fn_col       = arrow.column('filename').to_pylist()       if 'filename'   in cols else [''] * len(pid_col)
    mod_col      = arrow.column('modality').to_pylist()       if 'modality'   in cols else [''] * len(pid_col)
    text_col     = arrow.column('chunk_text').to_pylist()     if 'chunk_text' in cols else [''] * len(pid_col)
    att_col      = arrow.column('attachment_id').to_pylist()  if 'attachment_id' in cols else [''] * len(pid_col)
    cidx_col     = arrow.column('chunk_index').to_pylist()    if 'chunk_index' in cols else [0]  * len(pid_col)

    rows_for_proj = [
        (i, fn_col[i] or '', mod_col[i] or '', text_col[i] or '',
         att_col[i] or '', cidx_col[i])
        for i, p in enumerate(pid_col) if p == PROJECT_ID
    ]
    print(f"  Rows for this project: {len(rows_for_proj)}")

    # Modality breakdown
    by_mod = {}
    for _, fn, mod, _, _, _ in rows_for_proj:
        by_mod[mod] = by_mod.get(mod, 0) + 1
    if by_mod:
        print("  Modality breakdown:")
        for m, n in sorted(by_mod.items()):
            print(f"    {m or '(empty)':16s}  {n}")

    # Filename pattern breakdown
    n_pdoc = n_img = n_att = n_blank = 0
    pdoc_examples = []
    for _, fn, mod, text, att_id, cidx in rows_for_proj:
        if PDOC_RE.match(fn):
            n_pdoc += 1
            if len(pdoc_examples) < 5:
                pdoc_examples.append((fn, mod, att_id, cidx, text))
        elif IMG_RE.match(fn):
            n_img += 1
        elif fn:
            n_att += 1
        else:
            n_blank += 1

    print("  Filename pattern breakdown:")
    print(f"    project_doc_*    {n_pdoc}")
    print(f"    image_p*.png     {n_img}")
    print(f"    other (att)      {n_att}")
    print(f"    blank (email)    {n_blank}")

    if pdoc_examples:
        print(f"\n  Project-doc chunks (first {len(pdoc_examples)}):")
        for fn, mod, aid, cidx, txt in pdoc_examples:
            print(f"    filename:  {fn}")
            print(f"    modality:  {mod!r}")
            print(f"    att_id:    {aid}")
            print(f"    chunk_idx: {cidx}")
            print(f"    text[:200]: {txt[:200]!r}")
            print()

# ── Live vector search test ────────────────────────────────────────────────
print("\n" + "=" * 72)
print("Vector search: 'format specification LAS file'")
print("=" * 72)

from vector_store import VectorStore
vs = VectorStore()
hits = vs.search(PROJECT_ID, "format specification LAS file", k=20)

n_pdoc = n_other = 0
for i, h in enumerate(hits):
    fn = h.get('filename', '') or ''
    if PDOC_RE.match(fn):
        kind = 'PROJECT_DOC'
        n_pdoc += 1
    elif IMG_RE.match(fn):
        kind = 'image'; n_other += 1
    elif fn:
        kind = 'attachment'; n_other += 1
    else:
        kind = 'email'; n_other += 1
    score = h.get('score', h.get('_distance', 0)) or 0
    print(f"  [{i+1:2d}] {kind:12s}  score={score:.4f}  {fn[:60]}")

print(f"\n  Of {len(hits)} top results, {n_pdoc} project_doc and {n_other} other")
print()
print("=" * 72)