"""
DCIL Mail KG — Smart XLS Chunker for Distress Protocols
========================================================
Parses distress protocol spreadsheets (XLS/XLSX) into semantically
coherent chunks where each chunk contains ONE complete distress type
with all its severity levels, comments, and measurement criteria.

This is critical because the default AttachmentExtractor._xlsx()
dumps rows as flat pipe-delimited text, which loses the structured
relationship between distress type → severity → criteria. When a
user uploads a road photo and asks "what type of distress is this?",
the retrieval needs to match against complete distress definitions,
not disconnected rows.

Chunk structure (one per distress type):
  [DISTRESS PROTOCOL]
  Pavement Type: Asphalt (ACP)
  Rating Method: Manual
  Distress: Longitudinal Joint Distress
  Code: A_LONG_JNT
  Measurement: Length
  Description: Long crack generally within inches of the pavement center...

  Severity Levels:
  - Low: A crack with a mean width ≤ 6 mm; or a sealed crack...
  - Moderate: Any crack with a mean width > 6 mm and ≤ 19 mm...
  - High: Any crack with a mean width > 19 mm; or any crack...

  Comments: Any other details or explanations...

  Keywords: crack, pavement, distress, severity, road damage, ...

Usage:
  from xls_chunker import chunk_distress_xls
  chunks = chunk_distress_xls("/path/to/distress_protocol.xls")
  # Returns list of chunk dicts ready for VectorStore.upsert_attachment_chunks

The chunker auto-detects whether a spreadsheet is a distress protocol
by checking for signature sheet names and column patterns. Non-distress
spreadsheets fall through to the standard AttachmentExtractor path.
"""

from __future__ import annotations
import re
from typing import Optional


def is_distress_protocol(sheet_names: list[str]) -> bool:
    """
    Detect whether an XLS/XLSX file is a distress protocol based on
    sheet names. Returns True if it looks like a distress protocol.
    """
    names_lower = {s.strip().lower() for s in sheet_names}
    distress_indicators = {
        "manual distress", "automated distress", "distress overview",
        "project overview", "extra_images", "protocol update per client rq",
        "questions  queries", "selftest tool-optional",
    }
    # If at least 2 distress-specific sheets are present, it's a protocol
    matches = names_lower & distress_indicators
    return len(matches) >= 2


def chunk_distress_xls(filepath: str, doc_id: str = "",
                       filename: str = "",
                       max_chars_per_chunk: int = 3000) -> list[dict]:
    """
    Parse a distress protocol XLS/XLSX file into semantically grouped chunks.

    Returns a list of chunk dicts with keys:
      - chunk_text: the formatted text
      - chunk_index: sequential index
      - sheet_name: source sheet
      - distress_code: extracted code (e.g. "A_LONG_JNT") or ""
      - pavement_type: "ACP", "JCP", "CRCP", or ""
      - rating_method: "Manual" or "Automated"

    Processes these sheets:
      - Manual Distress → grouped distress chunks
      - Automated Distress → grouped distress chunks
      - Project Overview → single overview chunk
      - Protocol Update Per Client RQ → single update chunk
      - Questions Queries → single Q&A chunk
    """
    try:
        import xlrd
        wb = xlrd.open_workbook(filepath, formatting_info=False)
    except Exception:
        try:
            import openpyxl
            return _chunk_xlsx_openpyxl(filepath, doc_id, filename, max_chars_per_chunk)
        except Exception as e:
            print(f"  [XLS Chunker] Could not open {filename}: {e}")
            return []

    sheet_names = wb.sheet_names()
    if not is_distress_protocol(sheet_names):
        print(f"  [XLS Chunker] {filename} does not appear to be a distress protocol")
        return []

    all_chunks: list[dict] = []
    chunk_idx = 0

    # ── Process distress sheets ─────────────────────────────────────
    for sname in sheet_names:
        sname_lower = sname.strip().lower()

        if "manual distress" in sname_lower:
            sheet = wb.sheet_by_name(sname)
            distresses = _parse_distress_sheet(sheet, "Manual")
            for d in distresses:
                text = _format_distress_chunk(d)
                all_chunks.append({
                    "chunk_text":    text,
                    "chunk_index":   chunk_idx,
                    "sheet_name":    sname,
                    "distress_code": d.get("code", ""),
                    "pavement_type": d.get("pavement_type", ""),
                    "rating_method": "Manual",
                })
                chunk_idx += 1

        elif "automated distress" in sname_lower:
            sheet = wb.sheet_by_name(sname)
            distresses = _parse_distress_sheet(sheet, "Automated")
            for d in distresses:
                text = _format_distress_chunk(d)
                all_chunks.append({
                    "chunk_text":    text,
                    "chunk_index":   chunk_idx,
                    "sheet_name":    sname,
                    "distress_code": d.get("code", ""),
                    "pavement_type": d.get("pavement_type", ""),
                    "rating_method": "Automated",
                })
                chunk_idx += 1

        elif "project overview" in sname_lower:
            sheet = wb.sheet_by_name(sname)
            text = _parse_overview_sheet(sheet)
            if text:
                all_chunks.append({
                    "chunk_text":    text,
                    "chunk_index":   chunk_idx,
                    "sheet_name":    sname,
                    "distress_code": "",
                    "pavement_type": "",
                    "rating_method": "",
                })
                chunk_idx += 1

        elif "protocol update" in sname_lower:
            sheet = wb.sheet_by_name(sname)
            text = _parse_text_sheet(sheet, "Protocol Updates")
            if text:
                all_chunks.append({
                    "chunk_text":    text,
                    "chunk_index":   chunk_idx,
                    "sheet_name":    sname,
                    "distress_code": "",
                    "pavement_type": "",
                    "rating_method": "",
                })
                chunk_idx += 1

        elif "question" in sname_lower or "queries" in sname_lower:
            sheet = wb.sheet_by_name(sname)
            text = _parse_qa_sheet(sheet)
            if text:
                all_chunks.append({
                    "chunk_text":    text,
                    "chunk_index":   chunk_idx,
                    "sheet_name":    sname,
                    "distress_code": "",
                    "pavement_type": "",
                    "rating_method": "",
                })
                chunk_idx += 1

    print(f"  [XLS Chunker] {filename}: {len(all_chunks)} distress chunks created")
    return all_chunks


# ══════════════════════════════════════════════════════════════════════
#  Internal parsing functions
# ══════════════════════════════════════════════════════════════════════

# Pattern to extract distress code from definition text like:
#   "Longitudinal Joint Distress(A_LONG_JNT):  Rated as..."
#   "Patch Condition (J_PTCH_CON):  Rated as..."
_CODE_RE = re.compile(r'\(([A-Z]_[A-Z_]+)\)')

# Pattern to extract measurement unit from definition text:
#   "Rated as a length", "Rated as a Count", "Rated as an area"
_MEASURE_RE = re.compile(r'Rated as (?:a|an)\s+(\w+)', re.IGNORECASE)

# Severity labels — used to detect severity rows
_SEVERITY_LABELS = {"low", "moderate", "high", "none", "n/a"}

# Section header patterns — detect pavement type change
_SECTION_HEADERS = {
    "acp": "Asphalt Concrete Pavement (ACP)",
    "jcp": "Jointed Concrete Pavement (JCP)",
    "crcp": "Continuously Reinforced Concrete Pavement (CRCP)",
}


def _cell_text(sheet, row: int, col: int) -> str:
    """Safely get cell text, return empty string if out of bounds."""
    try:
        val = sheet.cell_value(row, col)
        if val is None:
            return ""
        return str(val).strip()
    except Exception:
        return ""


def _parse_distress_sheet(sheet, rating_method: str) -> list[dict]:
    """
    Parse a Manual Distress or Automated Distress sheet into a list
    of distress definition dicts.

    Each dict has:
      - name: "Longitudinal Joint Distress"
      - code: "A_LONG_JNT"
      - pavement_type: "ACP" / "JCP" / "CRCP"
      - measurement: "Length" / "Count" / "Area"
      - description: the full definition text
      - severities: [{"level": "Low", "criteria": "..."}, ...]
      - comments: "..."
      - rating_rules: "..." (if present)
      - rating_method: "Manual" / "Automated"
    """
    distresses = []
    current_pavement = ""
    current_distress = None

    for r in range(sheet.nrows):
        c0 = _cell_text(sheet, r, 0)
        c1 = _cell_text(sheet, r, 1)
        c2 = _cell_text(sheet, r, 2)
        c1_lower = c1.lower().strip()

        # ── Detect pavement type section header ──────────────────
        # "ACP (MANUAL Distresses)" or "JCP (MANUAL Distresses)" etc.
        c0_lower = c0.lower()
        for prefix, full_name in _SECTION_HEADERS.items():
            if c0_lower.startswith(prefix):
                current_pavement = prefix.upper()
                break

        # ── Detect distress type definition ──────────────────────
        # These are in column 1 and contain a code like (A_LONG_JNT)
        # and typically "Rated as a/an <unit>"
        # Skip rows that start with "Comments" — they're not definitions
        if c1_lower.startswith("comments"):
            if current_distress:
                comment_text = c1
                if ":" in comment_text:
                    comment_text = comment_text.split(":", 1)[1].strip()
                current_distress["comments"] = comment_text
            continue

        code_match = _CODE_RE.search(c1)
        if code_match and ("rated as" in c1.lower() or ":" in c1):
            # Save previous distress if any
            if current_distress:
                distresses.append(current_distress)

            code = code_match.group(1)
            # Extract name: everything before the parenthesized code
            name = c1[:c1.index("(")].strip()
            # Extract measurement
            measure_match = _MEASURE_RE.search(c1)
            measurement = measure_match.group(1).capitalize() if measure_match else ""

            current_distress = {
                "name":          name,
                "code":          code,
                "pavement_type": current_pavement,
                "measurement":   measurement,
                "description":   c1,
                "severities":    [],
                "comments":      "",
                "rating_rules":  "",
                "rating_method": rating_method,
            }
            continue

        # Also catch definitions without a code but with "Rated as"
        # like "Slab Replacement (J_SLAB_REPLA):  Rated as..."
        if not code_match and c1 and "rated as" in c1.lower() and ":" in c1:
            # Try broader code extraction
            broad_code = re.search(r'\(([A-Z][A-Z0-9_]+)\)', c1)
            if broad_code:
                if current_distress:
                    distresses.append(current_distress)
                code = broad_code.group(1)
                name = c1[:c1.index("(")].strip()
                measure_match = _MEASURE_RE.search(c1)
                measurement = measure_match.group(1).capitalize() if measure_match else ""
                current_distress = {
                    "name":          name,
                    "code":          code,
                    "pavement_type": current_pavement,
                    "measurement":   measurement,
                    "description":   c1,
                    "severities":    [],
                    "comments":      "",
                    "rating_rules":  "",
                    "rating_method": rating_method,
                }
                continue

        if not current_distress:
            # Check for rating rules section
            if c1 and "distress rating rules" in c1.lower():
                # Rating rules block — collect remaining rows
                rules_text = []
                for rr in range(r + 1, sheet.nrows):
                    rc1 = _cell_text(sheet, rr, 1)
                    rc2 = _cell_text(sheet, rr, 2)
                    if not rc1:
                        break
                    rules_text.append(f"{rc1}: {rc2}" if rc2 else rc1)
                if rules_text and distresses:
                    # Attach to the last distress or create a rules chunk
                    distresses[-1]["rating_rules"] = "\n".join(rules_text)
            continue

        # ── Detect severity row ──────────────────────────────────
        if c1_lower in _SEVERITY_LABELS:
            current_distress["severities"].append({
                "level":    c1.strip(),
                "criteria": c2,
            })
            continue

        # ── Detect rating rules ──────────────────────────────────
        if "rating rules" in c1_lower:
            if current_distress:
                distresses.append(current_distress)
                current_distress = None
            continue

    # Don't forget the last distress
    if current_distress:
        distresses.append(current_distress)

    return distresses


def _format_distress_chunk(d: dict) -> str:
    """
    Format a parsed distress definition into a rich text chunk
    optimized for embedding and retrieval.
    """
    parts = []
    parts.append("[DISTRESS PROTOCOL - PAVEMENT CONDITION ASSESSMENT]")
    parts.append("")

    if d.get("pavement_type"):
        pav_names = {
            "ACP": "Asphalt Concrete Pavement (ACP)",
            "JCP": "Jointed Concrete Pavement (JCP)",
            "CRCP": "Continuously Reinforced Concrete Pavement (CRCP)",
        }
        parts.append(f"Pavement Type: {pav_names.get(d['pavement_type'], d['pavement_type'])}")

    parts.append(f"Rating Method: {d.get('rating_method', 'Manual')}")
    parts.append(f"Distress Type: {d.get('name', '')}")

    if d.get("code"):
        parts.append(f"Vision Code: {d['code']}")

    if d.get("measurement"):
        parts.append(f"Unit of Measure: {d['measurement']}")

    parts.append("")
    parts.append(f"Definition: {d.get('description', '')}")
    parts.append("")

    # Severity levels
    if d.get("severities"):
        parts.append("Severity Levels:")
        for sev in d["severities"]:
            level = sev.get("level", "")
            criteria = sev.get("criteria", "")
            parts.append(f"  {level}: {criteria}")
        parts.append("")

    # Comments
    if d.get("comments"):
        parts.append(f"Rating Instructions: {d['comments']}")
        parts.append("")

    # Rating rules
    if d.get("rating_rules"):
        parts.append(f"Rating Rules: {d['rating_rules']}")
        parts.append("")

    # Keywords for retrieval — include both the specific distress
    # terms and general pavement damage vocabulary
    name_lower = d.get("name", "").lower()
    keywords = [
        "distress", "pavement", "road damage", "severity",
        "crack", "spall", "patch", "assessment", "rating",
        "low severity", "moderate severity", "high severity",
    ]
    # Add type-specific keywords
    if "crack" in name_lower or "crk" in d.get("code", "").lower():
        keywords.extend(["crack width", "sealed crack", "unsealed crack",
                         "spalling", "faulting"])
    if "patch" in name_lower:
        keywords.extend(["patch", "patching", "rutting", "repair"])
    if "edge" in name_lower:
        keywords.extend(["edge cracking", "shoulder", "unpaved"])
    if "alligator" in name_lower or "fatigue" in name_lower or "fatg" in d.get("code", "").lower():
        keywords.extend(["alligator cracking", "fatigue cracking",
                         "interconnected cracks", "wheel path"])
    if "block" in name_lower:
        keywords.extend(["block cracking", "rectangular", "pattern"])
    if "corner" in name_lower:
        keywords.extend(["corner break", "slab corner"])
    if "punchout" in name_lower:
        keywords.extend(["punchout", "spaced cracks"])
    if "pumping" in name_lower:
        keywords.extend(["pumping", "water bleeding", "ejection"])
    if "joint" in name_lower:
        keywords.extend(["joint distress", "joint seal", "dcracking"])
    if "slab" in name_lower:
        keywords.extend(["slab replacement", "concrete slab"])
    if "multiple" in name_lower or "shatter" in name_lower:
        keywords.extend(["multiple crack", "shattered slab", "blowup"])
    if "maintenance" in name_lower or "treatment" in name_lower:
        keywords.extend(["maintenance treatment", "overlay"])
    if "longitudinal" in name_lower:
        keywords.extend(["longitudinal crack", "parallel crack", "centerline"])
    if "transverse" in name_lower:
        keywords.extend(["transverse crack", "perpendicular crack"])
    if "ravelling" in name_lower or "ravel" in name_lower:
        keywords.extend(["ravelling", "surface deterioration"])

    parts.append(f"Keywords: {', '.join(set(keywords))}")

    return "\n".join(parts)


def _parse_overview_sheet(sheet) -> str:
    """Parse the Project Overview sheet into a single summary chunk."""
    parts = ["[PROJECT OVERVIEW - DISTRESS PROTOCOL]", ""]

    for r in range(min(sheet.nrows, 50)):
        row_vals = []
        for c in range(min(sheet.ncols, 10)):
            val = _cell_text(sheet, r, c)
            if val:
                row_vals.append(val)
        if row_vals:
            parts.append(" | ".join(row_vals))

    parts.append("")
    parts.append("Keywords: project overview, distress summary, "
                 "pavement types, rating methods, severity levels, "
                 "measurement units, vision codes")
    return "\n".join(parts)


def _parse_text_sheet(sheet, title: str) -> str:
    """Parse a simple text sheet (like Protocol Updates) into a chunk."""
    parts = [f"[{title.upper()}]", ""]

    for r in range(sheet.nrows):
        for c in range(sheet.ncols):
            val = _cell_text(sheet, r, c)
            if val:
                parts.append(val)

    return "\n".join(parts) if len(parts) > 2 else ""


def _parse_qa_sheet(sheet) -> str:
    """Parse the Questions & Queries sheet into a Q&A chunk."""
    parts = ["[DISTRESS RATING Q&A - FREQUENTLY ASKED QUESTIONS]", ""]

    for r in range(sheet.nrows):
        q = _cell_text(sheet, r, 0)
        a = _cell_text(sheet, r, 1)
        if q and a:
            parts.append(f"Q: {q}")
            parts.append(f"A: {a}")
            parts.append("")
        elif q:
            parts.append(q)

    parts.append("Keywords: questions, answers, distress rating, "
                 "clarification, protocol, FAQ")
    return "\n".join(parts) if len(parts) > 3 else ""


def _chunk_xlsx_openpyxl(filepath: str, doc_id: str,
                         filename: str,
                         max_chars: int) -> list[dict]:
    """Fallback for .xlsx files using openpyxl instead of xlrd."""
    # Placeholder — can be implemented if needed for .xlsx files
    print(f"  [XLS Chunker] openpyxl fallback not yet implemented for {filename}")
    return []


# ══════════════════════════════════════════════════════════════════════
#  Smoke test
# ══════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    import sys

    if len(sys.argv) < 2:
        print("Usage: python xls_chunker.py <path_to_xls>")
        sys.exit(1)

    filepath = sys.argv[1]
    chunks = chunk_distress_xls(filepath, filename=filepath.split("/")[-1])

    print(f"\n{'='*70}")
    print(f"  Total chunks: {len(chunks)}")
    print(f"{'='*70}\n")

    for c in chunks:
        code = c.get("distress_code", "")
        pav = c.get("pavement_type", "")
        method = c.get("rating_method", "")
        text = c["chunk_text"]
        print(f"[{c['chunk_index']:2d}] {pav:4s} | {method:10s} | {code:15s} | "
              f"{len(text):5d} chars")
        # Print first 3 lines of chunk text
        for line in text.split("\n")[:5]:
            print(f"     {line[:100]}")
        print()
