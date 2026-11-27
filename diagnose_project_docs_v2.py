#!/usr/bin/env python3
"""
Diagnostic v3: uses VectorStore's already-correct table-listing helper
so we don't fight lancedb version differences again.
"""
import sys, re

PROJECT_ID = sys.argv[1] if len(sys.argv) > 1 else "562e590b-c863-46ad-b4f0-5705becfd096"

print(f"Inspecting LanceDB for project {PROJECT_ID}")
print("=" * 72)

from vector_store import VectorStore
vs = VectorStore()

PDOC_RE = re.compile(r"^project_doc_[0-9a-f]+_")
IMG_RE  = re.compile(r"^image_p\d+_[0-9a-f]+\.png$")

# Use VectorStore's normalised list (handles lancedb version quirks)
table_names = vs._list_table_names()
print(f"\nTables: {table_names}")

for name in table_names:
    print(f"\n{'━' * 72}")
    print(f"Table: {name}")
    tbl = vs.db.open_table(name)
    print(f"  Total rows (all projects): {tbl.count_rows()}")

    # Pull rows as a list of dicts. Try several APIs.
    rows = None
    try:
        # Newer lancedb has to_arrow()
        arrow = tbl.to_arrow()
        cols = arrow.column_names
        n_rows = len(arrow)
        rows = [
            {c: arrow.column(c)[i].as_py() for c in cols}
            for i in range(n_rows)
        ]
    except AttributeError:
        try:
            # Some versions have to_list / to_pylist
            rows = list(tbl.to_pandas().to_dict('records'))
        except Exception:
            pass
    except Exception as e:
        print(f"  to_arrow failed: {e}")

    if rows is None:
        # Last-ditch: search with a dummy vector to dump rows
        try:
            rows = list(tbl.search([0.0] * 768).limit(10000).to_list())
        except Exception as e:
            print(f"  Could not enumerate rows: {e}")
            continue

    proj_rows = [r for r in rows if r.get('project_id') == PROJECT_ID]
    print(f"  Rows for this project: {len(proj_rows)}")

    # Modality breakdown
    by_mod = {}
    for r in proj_rows:
        m = r.get('modality') or '(empty)'
        by_mod[m] = by_mod.get(m, 0) + 1
    if by_mod:
        print("  Modality breakdown:")
        for m, n in sorted(by_mod.items()):
            print(f"    {m:16s}  {n}")

    # Filename pattern breakdown
    n_pdoc = n_img = n_att = n_blank = 0
    pdoc_examples = []
    for r in proj_rows:
        fn = r.get('filename') or ''
        if PDOC_RE.match(fn):
            n_pdoc += 1
            if len(pdoc_examples) < 5:
                pdoc_examples.append(r)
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
        for r in pdoc_examples:
            txt = (r.get('chunk_text') or '')[:200]
            print(f"    filename:  {r.get('filename')}")
            print(f"    modality:  {r.get('modality')!r}")
            print(f"    att_id:    {r.get('attachment_id')}")
            print(f"    chunk_idx: {r.get('chunk_index')}")
            print(f"    text[:200]: {txt!r}")
            print(f"    text length: {len(r.get('chunk_text') or '')}")
            print()

# ── Live vector search test ────────────────────────────────────────────────
print("\n" + "=" * 72)
print("Vector search: 'format specification LAS file'")
print("=" * 72)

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

print(f"\n  Of {len(hits)} top results: {n_pdoc} project_doc, {n_other} other")
print()
print("=" * 72)