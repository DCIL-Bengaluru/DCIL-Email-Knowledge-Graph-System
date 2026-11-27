"""
folder_ingest.py  —  Filesystem-based email ingestion.

Replaces the Windows-agent push model with a simple directory scan.

Expected layout at the root path:
    <root>/
        <DateFolder1>/
            Email_<n>.oxps       ← email file (.oxps/.xps/.pdf supported)
            <attachment1>.pdf       ← any non-Email_* file = attachment
            <attachment2>.docx
        <DateFolder2>/
            Email_<n>.pdf        ← PDF email exports work too
            ...

Email files can be exported from Outlook in either format:
  - OXPS/XPS via "Microsoft XPS Document Writer"
  - PDF via "Microsoft Print to PDF"
Both produce text-based output (no OCR needed). OXPS is parsed via the
embedded XML; PDF is parsed via PyMuPDF.

Public API:
    scan_email_folders(root_path) -> list[ParsedEmail]
        Walks the root, finds every folder containing an Email_*.{oxps,pdf},
        parses it, and attaches all sibling files as attachments.
    parse_email_file(path) -> dict
        Low-level: extract headers + body from a single email file.
        (parse_email_oxps remains as a backward-compatible alias.)
"""
from __future__ import annotations

import os
import re
import uuid
import base64
import hashlib
import zipfile
import datetime as dt
from pathlib import Path
from xml.etree import ElementTree as ET
from dataclasses import dataclass, field, asdict
from typing import Optional


# ── Header labels we recognise ──────────────────────────────────────────
# Outlook exports headers as label lines followed by value lines. Labels
# vary by user locale; we map English + Spanish variants to canonical keys.
HEADER_LABELS = {
    "from:":        "from",
    "de:":          "from",
    "sent:":        "sent",
    "enviado:":     "sent",
    "date:":        "sent",
    "to:":          "to",
    "para:":        "to",
    "cc:":          "cc",
    "subject:":     "subject",
    "asunto:":      "subject",
    "attachments:": "attachments",
}
HEADER_SET = set(HEADER_LABELS.keys())

# These are used to detect the body-start line. A line that looks like a
# greeting ("Hi ...", "Dear ...", "Hello ...") in a language we recognise
# is a strong signal that the header block ended.
BODY_GREETING_PAT = re.compile(
    r"^(hi|hello|hey|dear|good morning|good afternoon|good evening|"
    r"buenos dias|hola|estimad[oa])\b",
    re.IGNORECASE,
)


@dataclass
class ParsedEmail:
    """One email folder, ready to hand to the KG builder."""
    id:             str
    folder_path:    str
    folder_name:    str
    email_file:     str                          # name of the .oxps/.pdf
    subject:        str
    sender_name:    str
    sender_email:   str
    recipients:     list[str]
    cc:             list[str]
    date_time:      str                          # ISO 8601 if parseable, else raw
    date_raw:       str                          # original "Sent:" string
    body:           str                          # plain text body
    attachments:    list[dict]    = field(default_factory=list)
    # Each attachment: {filename, size, content_sha256, data_b64}
    images:         list[dict]    = field(default_factory=list)
    # Each image: {sha256, page_num, image_index, width, height,
    #              caption, context, png_b64}
    # Populated only for PDF emails; OXPS doesn't have inline images
    # in our use case (Outlook XPS exports rasterize images at the
    # whole-page level, not as separately addressable resources).


@dataclass
class ProjectDocument:
    """
    A reference document that lives in the special "Project Documents"
    folder under the email-records root. Project documents are
    distinct from email attachments:

    - Email attachments are tied to a specific email message (someone
      shared the file in a thread). They live in the same folder as
      the email export, are owned by it, and only make sense in the
      context of that thread.

    - Project documents are reference material that applies to the
      whole project regardless of any email — specifications,
      standards, work orders, formats. Asking "what does the format
      spec say about LAS files?" should retrieve from project docs,
      not from email attachments (even if the same PDF was once
      attached to an email).

    The KG layer treats them as a separate node type so retrieval
    surfaces them as their own citation kind in the chat UI. Each
    document's content gets text-extracted and embedded the same
    way attachments do, so they're searchable by content.

    For PDF project docs, inline images are also extracted (same
    pipeline as PDF emails — PyMuPDF, size filter ≥100x100/≥10KB,
    caption heuristic). These become their own searchable chunks via
    qwen2.5vl analysis, so questions like "show me the diagrams of
    ditch profiles in the spec" surface the actual figures from the
    PDF rather than producing a text-only walkthrough.
    """
    id:             str        # uuid (deterministic from folder+filename)
    filename:       str        # original filename, preserved
    folder_path:    str        # full path on disk
    file_size:      int        # bytes
    content_sha256: str        # for integrity checking + dedup
    data_b64:       str = ""   # base64-encoded bytes; empty in preview mode
    images:         list[dict] = field(default_factory=list)
    # Each image: {sha256, page_num, image_index, width, height,
    #              caption, context, png_b64}
    # Populated only for PDF project docs; non-PDF formats (docx,
    # xlsx) don't have a clean image-extraction story and are left
    # text-only.

    def to_backend_payload(self) -> dict:
        """Shape that main.py's /emails/batch + /attachments/store consume."""
        return {
            "id":              self.id,
            "messageId":       "",    # no RFC822 id when coming from a file
            "subject":         self.subject,
            "senderName":      self.sender_name,
            "senderEmail":     self.sender_email,
            "recipients":      "; ".join(self.recipients),
            "cc":              "; ".join(self.cc),
            "dateTime":        self.date_time,
            "body":            self.body,
            "folder":          "filesystem",
            "attachmentCount": len(self.attachments),
            "attachmentNames": [a["filename"] for a in self.attachments],
        }


# ══════════════════════════════════════════════════════════════════════
#  OXPS text extraction
# ══════════════════════════════════════════════════════════════════════

def _extract_oxps_text(path: str | Path) -> str:
    """
    Read an OXPS/XPS file and return its concatenated text content.

    XPS stores text as glyph runs. Each <Glyphs> element has a
    `UnicodeString` attribute carrying the human-readable text for that run.
    We parse every FixedPage (.fpage) XML under Documents/*/Pages/ and
    concatenate the glyphs in document order.

    Pages are separated by a blank line. Runs within a page join with
    newlines because the XPS layout rarely preserves linebreaks any other
    way, and greedy-join-with-space would run adjacent lines together.
    """
    pages: list[str] = []
    try:
        with zipfile.ZipFile(path) as zf:
            # Deterministic page order: sort by the numeric page name if
            # possible, otherwise lex sort.
            fpages = sorted(
                n for n in zf.namelist()
                if n.endswith(".fpage") and "/Pages/" in n
            )
            for fp in fpages:
                try:
                    root = ET.fromstring(zf.read(fp))
                except ET.ParseError:
                    continue
                parts: list[str] = []
                for elem in root.iter():
                    # Use local tag name; XPS namespace varies
                    # (xpsv1 vs openxps/v1.0) so don't hardcode it.
                    tag = elem.tag.split("}", 1)[-1] if "}" in elem.tag else elem.tag
                    if tag == "Glyphs":
                        s = elem.get("UnicodeString")
                        if s:
                            parts.append(s)
                pages.append("\n".join(parts))
    except (zipfile.BadZipFile, OSError) as e:
        raise ValueError(f"Cannot read OXPS {path}: {e}")
    return "\n\n".join(pages)


def _extract_pdf_text(path: str | Path) -> str:
    """
    Extract text from a PDF email export. Tries PyMuPDF first (faster +
    better layout), falls back to pdfplumber if PyMuPDF isn't installed.

    Both work because Outlook's "Microsoft Print to PDF" output is
    text-based (not scanned images), so any PDF text extractor handles it.

    PyMuPDF is the preferred path because the same library powers the
    inline-image extractor (_extract_pdf_images) — keeping both on the
    same backend means consistent text<->image positioning. But if it's
    not installed, we still want the email's text to come through; the
    user just won't get inline image extraction.
    """
    pages: list[str] = []

    # Try PyMuPDF first
    try:
        import pymupdf
        try:
            doc = pymupdf.open(str(path))
        except Exception as e:
            raise ValueError(f"Cannot open PDF {path}: {e}")
        try:
            for page in doc:
                try:
                    txt = page.get_text("text") or ""
                except Exception:
                    txt = ""
                pages.append(txt)
        finally:
            doc.close()
        return "\n\n".join(pages)
    except ImportError:
        pass  # fall through to pdfplumber

    # Fallback: pdfplumber. Already in the project for attachment PDF
    # extraction, so it's guaranteed available.
    try:
        import pdfplumber
    except ImportError:
        raise RuntimeError(
            "Cannot read PDF: neither PyMuPDF nor pdfplumber is installed. "
            "Install one of them: pip install pymupdf  (recommended) "
            "or pip install pdfplumber."
        )
    try:
        with pdfplumber.open(str(path)) as pdf:
            for page in pdf.pages:
                try:
                    txt = page.extract_text() or ""
                except Exception:
                    txt = ""
                pages.append(txt)
    except Exception as e:
        raise ValueError(f"Cannot open PDF {path}: {e}")
    return "\n\n".join(pages)


def _extract_email_text(path: str | Path) -> str:
    """
    Pick the right extractor based on file extension. Both OXPS/XPS and
    PDF email exports are supported â they look identical to the header
    parser once the text is out.
    """
    ext = Path(path).suffix.lower()
    if ext in (".oxps", ".xps"):
        return _extract_oxps_text(path)
    if ext == ".pdf":
        return _extract_pdf_text(path)
    raise ValueError(
        f"Unsupported email file extension {ext!r}. "
        f"Expected .oxps, .xps, or .pdf"
    )


# ── Image extraction (PDF only) ────────────────────────────────────────

# Filter thresholds: drop signature glyphs / icons / decorative bullets.
# 100x100 + 10KB is empirically the right cutoff for Outlook PDF
# exports — keeps real figures, drops phone/web/location signature icons
# and thin separator graphics.
_IMG_MIN_W     = 100
_IMG_MIN_H     = 100
_IMG_MIN_BYTES = 10_000

# How far above/below an image to look for caption text. The neighborhood
# is in PDF points (1/72"). 60pt ≈ 4 lines of body text — enough to catch
# "Fig N: ..." captions without sweeping in the next paragraph.
_IMG_CAPTION_PX = 60


def _extract_pdf_images(path: str | Path) -> list[dict]:
    """
    Pull substantive images out of a PDF and capture their surrounding
    text context so the vision model has something to anchor on.

    Returns a list of dicts, one per kept image:
      {
        "sha256":      str,    # of PNG bytes — used for dedup across pages
        "page_num":    int,    # 1-indexed
        "image_index": int,    # within-page sequence (0, 1, 2 ...)
        "width":       int,
        "height":      int,
        "caption":     str,    # ~1 line below (or above if none below)
        "context":     str,    # broader text block surrounding the image
        "png_bytes":   bytes,  # raw PNG-encoded image
      }

    Filters out images smaller than _IMG_MIN_W × _IMG_MIN_H or with PNG
    bytes under _IMG_MIN_BYTES, which removes most signature glyphs,
    bullet icons, and decorative graphics. A real figure in an Outlook
    PDF export is typically ≥400px wide.

    Same image referenced on multiple pages (e.g. a logo in a header)
    is deduplicated by SHA. We keep the first occurrence and discard
    later ones, since the caption near the first occurrence is most
    likely to be informative.
    """
    try:
        import pymupdf
    except ImportError:
        raise RuntimeError(
            "PDF image extraction needs PyMuPDF. Install with: "
            "pip install pymupdf"
        )

    out: list[dict] = []
    seen_shas: set[str] = set()

    try:
        doc = pymupdf.open(str(path))
    except Exception as e:
        raise ValueError(f"Cannot open PDF {path}: {e}")

    try:
        for page_idx, page in enumerate(doc):
            page_num = page_idx + 1
            page_rect = page.rect

            for img_idx, img_ref in enumerate(page.get_images(full=True)):
                xref = img_ref[0]

                # Render to PNG bytes. Convert non-RGB colorspaces (e.g.
                # CMYK from professional documents) so PNG export works.
                try:
                    pix = pymupdf.Pixmap(doc, xref)
                    if pix.colorspace is None:
                        # Mask images have no colorspace; skip.
                        pix = None
                        continue
                    if pix.colorspace.name not in ("DeviceRGB", "DeviceGray"):
                        pix = pymupdf.Pixmap(pymupdf.csRGB, pix)
                    png_bytes = pix.tobytes("png")
                    width, height = pix.width, pix.height
                    pix = None
                except Exception:
                    # Some embedded images use codecs PyMuPDF can't
                    # decode (rare). Skip rather than fail the whole
                    # email parse.
                    continue

                # Apply size/byte filter
                if (width < _IMG_MIN_W or
                    height < _IMG_MIN_H or
                    len(png_bytes) < _IMG_MIN_BYTES):
                    continue

                # Dedup by content hash
                sha = hashlib.sha256(png_bytes).hexdigest()
                if sha in seen_shas:
                    continue
                seen_shas.add(sha)

                # Locate the image's bounding box on the page.
                # get_image_rects returns all placements; take first.
                try:
                    rects = page.get_image_rects(xref)
                except Exception:
                    rects = []
                rect = rects[0] if rects else None

                caption, context = "", ""
                if rect is not None:
                    # Text immediately below — usually the caption
                    below_rect = pymupdf.Rect(
                        max(rect.x0 - 20, 0),
                        rect.y1,
                        min(rect.x1 + 20, page_rect.x1),
                        min(rect.y1 + _IMG_CAPTION_PX, page_rect.y1),
                    )
                    above_rect = pymupdf.Rect(
                        max(rect.x0 - 20, 0),
                        max(rect.y0 - _IMG_CAPTION_PX, 0),
                        min(rect.x1 + 20, page_rect.x1),
                        rect.y0,
                    )
                    try:
                        below_text = (page.get_text("text", clip=below_rect) or "").strip()
                        above_text = (page.get_text("text", clip=above_rect) or "").strip()
                    except Exception:
                        below_text, above_text = "", ""

                    # Heuristic for picking the caption:
                    #   1. If the line below starts with "Fig"/"Figure"
                    #      (any case), it's the canonical caption.
                    #   2. Otherwise prefer below-text, but skip lines
                    #      that look like a page number (just digits).
                    #   3. Fall back to above-text's last line.
                    cap_line = ""
                    if below_text:
                        below_lines = [l.strip() for l in below_text.splitlines()
                                       if l.strip()]
                        # Look for a "Fig" caption anywhere in the first
                        # few lines below
                        for bl in below_lines[:3]:
                            if re.match(r"(?i)^fig(?:ure)?\b", bl):
                                cap_line = bl
                                break
                        # If no Fig caption, take first non-trivial line
                        if not cap_line:
                            for bl in below_lines[:3]:
                                # Skip pure numbers (page numbers) and
                                # very short single-word labels (≤2 chars)
                                if not bl.isdigit() and len(bl) > 2:
                                    cap_line = bl
                                    break
                    if not cap_line and above_text:
                        # Fall back to the last meaningful line above
                        above_lines = [l.strip() for l in above_text.splitlines()
                                       if l.strip()]
                        for al in reversed(above_lines[-3:]):
                            if re.match(r"(?i)^fig(?:ure)?\b", al):
                                cap_line = al
                                break
                        if not cap_line:
                            for al in reversed(above_lines):
                                if not al.isdigit() and len(al) > 2:
                                    cap_line = al
                                    break
                    caption = cap_line[:300]

                    # Broader context — both sides — for retrieval
                    # purposes. Trim to a reasonable size.
                    context_parts = []
                    if above_text:
                        context_parts.append(above_text[-400:])
                    if below_text:
                        context_parts.append(below_text[:400])
                    context = "\n".join(context_parts).strip()

                out.append({
                    "sha256":      sha,
                    "page_num":    page_num,
                    "image_index": img_idx,
                    "width":       width,
                    "height":      height,
                    "caption":     caption,
                    "context":     context,
                    "png_bytes":   png_bytes,
                })
    finally:
        doc.close()

    return out


def _extract_email_images(path: str | Path) -> list[dict]:
    """
    Image extraction router. PDF emails return images; OXPS/XPS return
    an empty list (Outlook's XPS exports rasterize whole pages, so
    images aren't separately addressable resources we can pull cleanly).
    """
    ext = Path(path).suffix.lower()
    if ext == ".pdf":
        return _extract_pdf_images(path)
    return []  # OXPS/XPS — no inline images we can extract



# ══════════════════════════════════════════════════════════════════════
#  Header & body parsing
# ══════════════════════════════════════════════════════════════════════

def _normalize_semicolon_list(s: str) -> list[str]:
    """Split 'a@x; b@y; c@z' into ['a@x', 'b@y', 'c@z'], trimming empties."""
    if not s:
        return []
    # Tolerate commas too, though Outlook uses semicolons
    parts = re.split(r"[;,]\s*", s)
    return [p.strip().strip("'").strip('"') for p in parts if p.strip()]


def _split_sender(raw: str) -> tuple[str, str]:
    """
    Split 'Name <addr@x>' into (name, email). If the raw string is just
    an email, name = ''. If it's just a name, email = ''.
    """
    raw = (raw or "").strip()
    if not raw:
        return "", ""
    m = re.match(r"^(.*?)\s*<([^>]+)>\s*$", raw)
    if m:
        return m.group(1).strip().strip("'").strip('"'), m.group(2).strip().lower()
    # Maybe it's a bare email
    if "@" in raw and " " not in raw.strip():
        return "", raw.strip().lower()
    return raw, ""


def _parse_sent_to_iso(sent_raw: str) -> str:
    """
    Convert an Outlook 'Sent:' string like '05 March 2026 17:22' to
    ISO 8601 'YYYY-MM-DDTHH:MM:SS'. Returns '' if unparseable.

    Tries multiple common formats (English + Spanish). Falls back to
    returning the raw string untouched if nothing matches, so downstream
    still has *something* to work with.
    """
    if not sent_raw:
        return ""
    s = sent_raw.strip()

    # Common Outlook header formats
    candidates = [
        "%d %B %Y %H:%M",            # 05 March 2026 17:22
        "%d %B %Y %H:%M:%S",         # 05 March 2026 17:22:00
        "%B %d, %Y %H:%M",           # March 5, 2026 17:22
        "%B %d, %Y %I:%M %p",        # March 5, 2026 5:22 PM
        "%d/%m/%Y %H:%M",            # 05/03/2026 17:22
        "%m/%d/%Y %H:%M",            # 03/05/2026 17:22
        "%Y-%m-%d %H:%M",            # 2026-03-05 17:22
        "%Y-%m-%dT%H:%M:%S",         # already ISO
    ]
    for fmt in candidates:
        try:
            return dt.datetime.strptime(s, fmt).isoformat(timespec="seconds")
        except ValueError:
            continue
    return s  # give up — return raw


def _parse_headers_and_body(text: str) -> dict:
    """
    Walk the raw OXPS text line-by-line, extracting header fields and
    identifying where the body starts.

    Strategy:
      1. Iterate lines. When a line (case-insensitively, stripped) matches
         a known header label ('from:', 'to:', 'sent:', 'subject:',
         'attachments:', plus Spanish variants), start capturing the
         following non-empty lines as that header's value.
      2. The header block ends when we see either:
           - a blank line followed by a non-label line, OR
           - a line that starts with a greeting keyword (BODY_GREETING_PAT)
      3. Only the FIRST occurrence of each header is kept — this captures
         the outermost email and ignores quoted-reply headers further down.

    Returns: {from, sent, to, cc, subject, attachments, body}
    """
    lines = text.splitlines()
    headers: dict[str, str] = {}
    current_key: Optional[str] = None
    buf: list[str] = []
    body_start_idx: Optional[int] = None

    def _flush():
        nonlocal current_key, buf
        if current_key and buf:
            val = " ".join(s for s in buf if s.strip()).strip()
            if current_key not in headers:
                headers[current_key] = val
        current_key = None
        buf = []

    for i, line in enumerate(lines):
        stripped = line.strip()
        low = stripped.lower()

        # Known header label line?
        if low in HEADER_SET:
            _flush()
            current_key = HEADER_LABELS[low]
            continue

        # Greeting = body starts here
        if BODY_GREETING_PAT.match(stripped):
            _flush()
            body_start_idx = i
            break

        if current_key:
            if not stripped:
                # Blank line during a header — if we already have content
                # for this header, treat the blank line as the header
                # terminator. This is what Outlook's PDF export uses.
                if buf:
                    _flush()
                continue
            # For 'subject', we expect usually one line. If we already
            # have one non-empty captured and hit another, it's probably
            # a wrapped subject. But we still want the full subject.
            # The body_start detection above handles the real boundary.
            buf.append(stripped)
        # else: pre-header preamble (the top-of-page email address line,
        # e.g. "sveena@datacollectionindia.co.in") — ignore.

    # EOF without greeting — flush anything pending
    if current_key and buf:
        _flush()

    body_lines = lines[body_start_idx:] if body_start_idx is not None else []
    body = "\n".join(body_lines).strip()

    # Clean up attachments field: it's a filename list but may have trailing
    # non-header text that snuck in before body_start was detected. Keep
    # only the first non-empty line of the captured attachments string.
    if "attachments" in headers:
        first_line = headers["attachments"].split("  ", 1)[0].strip()
        headers["attachments"] = first_line

    return {
        "from":        headers.get("from", ""),
        "sent":        headers.get("sent", ""),
        "to":          headers.get("to", ""),
        "cc":          headers.get("cc", ""),
        "subject":     headers.get("subject", ""),
        "attachments": headers.get("attachments", ""),
        "body":        body,
    }


def parse_email_file(path: str | Path) -> dict:
    """
    Parse an exported email file (OXPS, XPS, or PDF) into structured fields.

    Returns a dict with keys:
      from, sent (raw), date_time (ISO), to, cc, subject,
      attachments (text from header), body, raw_text,
      images (list[dict])      — only populated for PDF inputs

    This is the low-level parser. For folder-level ingestion use
    scan_email_folders() instead.
    """
    raw = _extract_email_text(path)
    parsed = _parse_headers_and_body(raw)
    parsed["date_time"] = _parse_sent_to_iso(parsed["sent"])
    parsed["raw_text"]  = raw
    # Image extraction is best-effort; failures shouldn't kill the
    # whole email parse since the text content is the primary value.
    try:
        parsed["images"] = _extract_email_images(path)
    except Exception as e:
        print(f"  [image extract] {Path(path).name}: {e}")
        parsed["images"] = []
    return parsed


# Back-compat alias â earlier versions only handled OXPS so this name was
# widely used. New code should call parse_email_file().
parse_email_oxps = parse_email_file


# ══════════════════════════════════════════════════════════════════════
#  Folder-level scan
# ══════════════════════════════════════════════════════════════════════

def _load_attachment(path: Path, include_bytes: bool = True) -> dict:
    """Read a file and produce an attachment dict for backend ingest."""
    data = path.read_bytes()
    sha  = hashlib.sha256(data).hexdigest()
    out = {
        "filename":       path.name,
        "size":           len(data),
        "content_sha256": sha,
    }
    if include_bytes:
        out["data_b64"] = base64.b64encode(data).decode("ascii")
    return out


def _is_email_file(p: Path) -> bool:
    """
    The email file is identified by an `Email_` filename prefix and a
    supported extension: OXPS/XPS (Outlook XPS Document Writer) or PDF
    (Outlook Print to PDF). Both export paths give us text we can parse.
    """
    return (
        p.is_file()
        and p.suffix.lower() in (".oxps", ".xps", ".pdf")
        and p.stem.lower().startswith("email_")
    )


# Folder name conventions for the project documents bucket. We accept
# the canonical English spelling and the typo that's already in use
# in the field, so renaming isn't a hard requirement.  Case-insensitive
# match against the full directory name.
_PROJECT_DOCS_FOLDER_NAMES = frozenset(s.lower() for s in (
    "project documents",     # canonical
    "project document",       # singular variant
    "project documets",       # observed typo (missing 'n')
    "project_documents",      # underscore variant
    "project-documents",      # hyphen variant
    "project docs",           # short form
    "project_docs",           # short form underscore
    "project-docs",           # short form hyphen
    "projectdocs",            # no space
))


def _is_project_documents_folder(p: Path) -> bool:
    """
    Identify the special bucket for project-level reference documents.

    These are NOT emails; they're specifications, work orders, format
    docs, etc. that apply across the whole project. The KG ingest
    pipeline treats them as a separate source kind so retrieval can
    distinguish "the spec says X" from "an email attachment contains X".
    """
    return p.is_dir() and p.name.lower() in _PROJECT_DOCS_FOLDER_NAMES


# File extensions accepted as project documents. Matches what the
# AttachmentExtractor in graph_builder.py can handle.
_PROJECT_DOC_EXTS = frozenset((
    ".pdf", ".docx", ".doc",
    ".xlsx", ".xls",
    ".pptx", ".ppt",
    ".txt", ".md", ".csv",
))


def _load_project_document(path: Path, root_folder: str,
                           include_bytes: bool = True) -> ProjectDocument | None:
    """
    Read one project document file from disk. Returns None on read
    failure (the caller should keep going with the rest of the bucket
    rather than abort the whole scan).

    For PDF docs, we ALSO extract inline images using PyMuPDF — same
    pipeline as PDF emails. This lets visual questions about the spec
    ("show me the diagrams of ditch profiles") surface actual figures
    from the document rather than producing text-only descriptions.
    Non-PDF docs (docx, xlsx, etc.) return [] for images; we don't have
    a robust extraction story for those formats yet.
    """
    try:
        size = path.stat().st_size
        data = path.read_bytes()
    except Exception as e:
        print(f"  [ProjectDocs] {path.name}: read failed — {e}")
        return None

    sha = hashlib.sha256(data).hexdigest()
    # Deterministic ID so re-ingesting the same project doc into the
    # same project is idempotent (matches the dedup pattern we use
    # for emails). Combines the folder name and file path so two
    # docs with the same content but different names get distinct IDs.
    doc_id_key = f"{root_folder}||{path.name}".lower()
    doc_id = str(uuid.uuid5(uuid.NAMESPACE_URL, doc_id_key))

    # ── Inline image extraction for PDF project docs ─────────────────
    # Reuses _extract_pdf_images, the exact same routine used for PDF
    # emails. Same size filter, same caption heuristic, same SHA dedup
    # within-doc. We catch all exceptions here because image extraction
    # failure should not block text indexing — a doc with broken images
    # is still useful as text.
    raw_images: list[dict] = []
    if path.suffix.lower() == ".pdf":
        try:
            raw_images = _extract_pdf_images(path)
        except Exception as e:
            print(f"  [ProjectDocs] {path.name}: image extraction failed — {e}")
            raw_images = []

    images_payload: list[dict] = []
    for img in raw_images:
        entry = {
            "sha256":      img["sha256"],
            "page_num":    img["page_num"],
            "image_index": img["image_index"],
            "width":       img["width"],
            "height":      img["height"],
            "caption":     img["caption"],
            "context":     img["context"],
        }
        if include_bytes:
            entry["png_b64"] = base64.b64encode(img["png_bytes"]).decode("ascii")
        images_payload.append(entry)

    return ProjectDocument(
        id             = doc_id,
        filename       = path.name,
        folder_path    = str(path),
        file_size      = size,
        content_sha256 = sha,
        data_b64       = base64.b64encode(data).decode("ascii") if include_bytes else "",
        images         = images_payload,
    )


def scan_root(
    root_path: str | Path,
    include_attachment_bytes: bool = True,
) -> tuple[list[ParsedEmail], list[ProjectDocument]]:
    """
    Walk root_path and split children into:
      - email folders (containing Email_*.{oxps,xps,pdf})
      - the special "Project Documents" bucket (any reference docs)

    Both lists are returned together so the caller can ingest them in
    the same transaction. An error parsing one folder does not abort
    the scan — errors are logged and the folder is skipped.

    include_attachment_bytes=False does not load any file bytes — both
    email attachments and project documents come back with empty
    `data_b64` fields. Useful for the preview-folder endpoint.
    """
    root = Path(root_path)
    if not root.exists():
        raise FileNotFoundError(f"Root does not exist: {root}")
    if not root.is_dir():
        raise NotADirectoryError(f"Not a directory: {root}")

    emails:        list[ParsedEmail]      = []
    project_docs:  list[ProjectDocument]  = []

    for child in sorted(root.iterdir()):
        if not child.is_dir():
            continue

        # ── The special project-docs bucket ──────────────────────────
        if _is_project_documents_folder(child):
            print(f"  [ProjectDocs] Scanning bucket: {child.name}")
            for f in sorted(child.iterdir()):
                if not f.is_file():
                    continue
                if f.suffix.lower() not in _PROJECT_DOC_EXTS:
                    print(f"  [ProjectDocs] Skipping unsupported file: {f.name}")
                    continue
                doc = _load_project_document(
                    f, child.name,
                    include_bytes=include_attachment_bytes,
                )
                if doc is not None:
                    project_docs.append(doc)
            continue

        # ── Email folder (existing behavior) ─────────────────────────
        try:
            emails.extend(_scan_one_email_folder(
                child, include_attachment_bytes=include_attachment_bytes,
            ))
        except Exception as e:
            print(f"  [FolderScan] {child.name}: parse failed — {e}")
            continue

    return emails, project_docs


def scan_email_folders(
    root_path: str | Path,
    include_attachment_bytes: bool = True,
) -> list[ParsedEmail]:
    """
    Back-compat wrapper that returns just the email list, ignoring any
    project documents bucket. Existing callers using this function
    won't see project docs — they need to switch to scan_root() to
    get both.

    Folders without an Email_*.{oxps,xps,pdf} are skipped. An error
    parsing one folder does not abort the whole scan.

    include_attachment_bytes=False returns attachments with only
    filename/size/sha — useful for a dry-run preview without loading
    megabytes of PDFs into memory.
    """
    emails, _ = scan_root(root_path,
                          include_attachment_bytes=include_attachment_bytes)
    return emails


def _deterministic_id(folder_name: str, subject: str, sent: str) -> str:
    """
    Build a stable UUID from folder + subject + sent time. This lets
    re-ingestion of the same folder produce the same email id (so
    subsequent scans dedupe naturally rather than creating duplicates).
    """
    key = f"{folder_name}||{subject}||{sent}".lower()
    return str(uuid.uuid5(uuid.NAMESPACE_URL, key))


def _scan_one_email_folder(
    child: Path,
    include_attachment_bytes: bool = True,
) -> list[ParsedEmail]:
    """
    Parse a single email folder. Returns 0 or 1 ParsedEmail objects
    (the list shape exists so callers can flatten with extend()).

    Returns [] if the folder has no recognized email file. Raises on
    parse errors so the caller can decide whether to skip-and-continue
    or abort.
    """
    email_files = [p for p in child.iterdir() if _is_email_file(p)]
    if not email_files:
        return []   # not an email folder — skip silently
    if len(email_files) > 1:
        print(f"  [FolderScan] {child.name}: {len(email_files)} email "
              f"files found — using first: {email_files[0].name}")
    email_file = email_files[0]

    parsed_text = parse_email_oxps(email_file)

    sender_name, sender_email = _split_sender(parsed_text["from"])
    recipients = _normalize_semicolon_list(parsed_text["to"])
    cc_list    = _normalize_semicolon_list(parsed_text["cc"])

    # Attachments = every non-email file in the folder
    atts: list[dict] = []
    for p in sorted(child.iterdir()):
        if p.is_file() and not _is_email_file(p):
            try:
                atts.append(_load_attachment(p, include_attachment_bytes))
            except Exception as e:
                print(f"  [FolderScan] {child.name}: failed to read "
                      f"attachment {p.name} — {e}")

    email_id = _deterministic_id(
        child.name,
        parsed_text["subject"],
        parsed_text["sent"],
    )

    # Images extracted from the email file itself (PDFs only — OXPS
    # gives back []). We base64-encode bytes here so the same JSON
    # payload format used for attachments works for images too.
    raw_images = parsed_text.get("images", []) or []
    images_payload: list[dict] = []
    for img in raw_images:
        entry = {
            "sha256":      img["sha256"],
            "page_num":    img["page_num"],
            "image_index": img["image_index"],
            "width":       img["width"],
            "height":      img["height"],
            "caption":     img["caption"],
            "context":     img["context"],
        }
        if include_attachment_bytes:
            entry["png_b64"] = base64.b64encode(img["png_bytes"]).decode("ascii")
        images_payload.append(entry)

    return [ParsedEmail(
        id            = email_id,
        folder_path   = str(child),
        folder_name   = child.name,
        email_file    = email_file.name,
        subject       = parsed_text["subject"],
        sender_name   = sender_name,
        sender_email  = sender_email,
        recipients    = recipients,
        cc            = cc_list,
        date_time     = parsed_text["date_time"],
        date_raw      = parsed_text["sent"],
        body          = parsed_text["body"],
        attachments   = atts,
        images        = images_payload,
    )]


# ══════════════════════════════════════════════════════════════════════
#  CLI (manual testing)
# ══════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    import sys, json
    if len(sys.argv) < 2:
        print("Usage: python folder_ingest.py <Email_Records_root> [--with-bytes]")
        sys.exit(1)

    root = sys.argv[1]
    with_bytes = "--with-bytes" in sys.argv

    emails, project_docs = scan_root(root, include_attachment_bytes=with_bytes)
    print(f"Found {len(emails)} email folder(s) and "
          f"{len(project_docs)} project document(s) in {root}\n")
    for e in emails:
        print("=" * 72)
        print(f"  FOLDER:  {e.folder_name}")
        print(f"  ID:      {e.id}")
        print(f"  FROM:    {e.sender_name} <{e.sender_email}>")
        print(f"  DATE:    {e.date_time}  (raw: {e.date_raw})")
        print(f"  TO:      {', '.join(e.recipients)[:100]}")
        print(f"  CC:      {', '.join(e.cc)[:100]}")
        print(f"  SUBJECT: {e.subject}")
        print(f"  BODY:    {len(e.body)} chars")
        print(f"  ATTS:    {len(e.attachments)}")
        print(f"  IMGS:    {len(e.images)}")
        for a in e.attachments:
            print(f"     - {a['filename']} ({a['size']:,} bytes)")

    if project_docs:
        print()
        print("=" * 72)
        print(f"  PROJECT DOCUMENTS ({len(project_docs)}):")
        for d in project_docs:
            print(f"     - {d.filename} ({d.file_size:,} bytes, "
                  f"sha {d.content_sha256[:12]}…)")