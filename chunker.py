"""
DCIL Mail KG — Chunker
=======================
Thread-aware email splitting + token-aware chunking.

Key insight: project mails accumulate reply history. Each reply is
semantically distinct and should be retrievable separately. Truncating
at 8000 chars silently drops the oldest (and often most important)
context at the bottom of the thread.

Strategy:
  1. Split body on reply separators ("On [date] X wrote:", "From: X")
  2. Keep each reply as its own unit with its own metadata
  3. Chunk long individual replies to ~500 tokens with 50-token overlap
  4. For attachments: simple sliding-window chunking

Token counting: use tiktoken's cl100k_base (GPT-4 tokenizer) as a
proxy for local models. It's close enough for size budgeting.
"""

from __future__ import annotations

import re
from typing import Iterable


# ─── Token counting ────────────────────────────────────────────────────────────

_ENCODING = None

def _get_encoding():
    """Lazy-load tiktoken. Falls back to char/4 approximation if unavailable."""
    global _ENCODING
    if _ENCODING is None:
        try:
            import tiktoken
            _ENCODING = tiktoken.get_encoding("cl100k_base")
        except Exception:
            _ENCODING = "fallback"
    return _ENCODING


def count_tokens(text: str) -> int:
    enc = _get_encoding()
    if enc == "fallback":
        return max(1, len(text) // 4)
    return len(enc.encode(text or ""))


# ─── Thread splitting ──────────────────────────────────────────────────────────

# Matches common reply separators:
#   "On Wed, Apr 8, 2026 at 10:30 AM Rajesh Kumar <r@dcil.com> wrote:"
#   "On 08/04/2026 10:30, Rajesh wrote:"
#   "From: Rajesh Kumar <r@dcil.com>\nSent: Wednesday, April 8, 2026..."
#   "-----Original Message-----"
#   "________________________________"
_REPLY_SEPARATORS = [
    # "On <date> <name> wrote:"
    re.compile(
        r'(?:^|\n)\s*On\s+.{5,150}?\s+wrote:\s*\n',
        re.IGNORECASE | re.DOTALL
    ),
    # Outlook "From: ... Sent: ..." header block
    re.compile(
        r'(?:^|\n)\s*From:\s+.{2,200}\n\s*Sent:\s+',
        re.IGNORECASE
    ),
    # Outlook plain-text separator
    re.compile(r'(?:^|\n)\s*-{2,}\s*Original Message\s*-{2,}\s*\n', re.IGNORECASE),
    # Outlook HTML-converted separator (long underscore line)
    re.compile(r'(?:^|\n)_{10,}\s*\n'),
]


def split_thread(body: str) -> list[str]:
    """
    Split an email body into its reply segments, newest first.

    Returns a list where element 0 is the latest reply (the one the
    sender actually wrote) and subsequent elements are quoted history.

    If no separators match, returns [body] unchanged.
    """
    if not body:
        return []

    # Find the earliest separator match across all patterns
    text = body
    segments: list[str] = []

    while True:
        earliest = None
        for pat in _REPLY_SEPARATORS:
            m = pat.search(text)
            if m and (earliest is None or m.start() < earliest.start()):
                earliest = m
        if not earliest:
            break
        before = text[:earliest.start()].strip()
        if before:
            segments.append(before)
        text = text[earliest.end():]

    tail = text.strip()
    if tail:
        segments.append(tail)

    if not segments:
        return [body.strip()] if body.strip() else []

    return segments

def chunk_text_with_pages(pages: list[tuple[int, str]], target_tokens: int = 500) -> list[dict]:
    """
    Chunk text while preserving page boundaries for citation purposes.

    pages: [(page_num, page_text), ...]
    Returns: [{"chunk_text": ..., "chunk_index": ..., "page_num": ...}, ...]

    A chunk never spans two pages. If a single page's text exceeds
    target_tokens, it is split further (on paragraph, then sentence
    boundaries) but every sub-chunk keeps the same page_num.
    """
    import re

    def _split_page(text: str, target: int) -> list[str]:
        text = text.strip()
        if not text:
            return []
        if count_tokens(text) <= target:
            return [text]

        # First try splitting on paragraph breaks
        paras = [p.strip() for p in re.split(r"\n\s*\n", text) if p.strip()]
        if len(paras) <= 1:
            # No paragraph breaks — split on sentences instead
            paras = [s.strip() for s in re.split(r"(?<=[.!?])\s+", text) if s.strip()]

        chunks = []
        buf = ""
        for p in paras:
            candidate = (buf + "\n\n" + p).strip() if buf else p
            if count_tokens(candidate) > target and buf:
                chunks.append(buf)
                buf = p
            else:
                buf = candidate
        if buf:
            chunks.append(buf)

        # Safety: if any chunk is still oversized (single giant paragraph),
        # hard-split it by character count as a last resort.
        final = []
        for c in chunks:
            if count_tokens(c) <= target * 1.5:
                final.append(c)
            else:
                approx_chars = target * 4  # rough tokens->chars estimate
                for i in range(0, len(c), approx_chars):
                    piece = c[i:i + approx_chars].strip()
                    if piece:
                        final.append(piece)
        return final

    out = []
    idx = 0
    for page_num, page_text in pages:
        if not page_text or not page_text.strip():
            continue
        for piece in _split_page(page_text, target_tokens):
            out.append({
                "chunk_text": piece,
                "chunk_index": idx,
                "page_num": page_num,
            })
            idx += 1
    return out

# ─── Sliding-window chunking ──────────────────────────────────────────────────

def chunk_text(text: str, target_tokens: int = 500,
               overlap_tokens: int = 50,
               max_tokens: int = 800) -> list[str]:
    """
    Split text into overlapping chunks of ~target_tokens each.
    Prefers splitting at sentence/paragraph boundaries.

    Returns list of chunk strings.
    """
    text = (text or "").strip()
    if not text:
        return []

    n_tokens = count_tokens(text)
    if n_tokens <= max_tokens:
        return [text]

    # Split into paragraphs first, then sentences if still too long
    paragraphs = [p.strip() for p in re.split(r'\n\s*\n', text) if p.strip()]

    chunks: list[str] = []
    current: list[str] = []
    current_tokens = 0

    def _flush():
        nonlocal current, current_tokens
        if current:
            chunks.append("\n\n".join(current))
            # Keep tail for overlap
            if overlap_tokens > 0 and chunks:
                # Take last paragraph of chunk as overlap seed
                tail = current[-1]
                tail_tokens = count_tokens(tail)
                if tail_tokens < overlap_tokens * 2:
                    current = [tail]
                    current_tokens = tail_tokens
                    return
            current = []
            current_tokens = 0

    for para in paragraphs:
        p_tokens = count_tokens(para)

        # If single paragraph exceeds max, split by sentences
        if p_tokens > max_tokens:
            _flush()
            sentences = _split_sentences(para)
            buf: list[str] = []
            buf_tokens = 0
            for sent in sentences:
                s_tokens = count_tokens(sent)
                if buf_tokens + s_tokens > target_tokens and buf:
                    chunks.append(" ".join(buf))
                    # overlap: keep last sentence
                    if overlap_tokens > 0:
                        buf        = [buf[-1]]
                        buf_tokens = count_tokens(buf[0])
                    else:
                        buf        = []
                        buf_tokens = 0
                buf.append(sent)
                buf_tokens += s_tokens
            if buf:
                chunks.append(" ".join(buf))
            continue

        # Normal paragraph — accumulate
        if current_tokens + p_tokens > target_tokens and current:
            _flush()
        current.append(para)
        current_tokens += p_tokens

        if current_tokens >= target_tokens:
            _flush()

    _flush()
    return [c for c in chunks if c.strip()]


def _split_sentences(text: str) -> list[str]:
    """Simple sentence splitter. Good enough for chunking purposes."""
    # Split on . ! ? followed by space + capital or newline
    parts = re.split(r'(?<=[.!?])\s+(?=[A-Z])|\n', text)
    return [p.strip() for p in parts if p.strip()]


# ─── High-level: email → chunks ────────────────────────────────────────────────

def chunk_email(email: dict, target_tokens: int = 500) -> list[dict]:
    """
    Given an email dict with at least 'id', 'subject', 'body_text',
    'sender_name', 'sender_email', 'date_time', return a list of
    chunk dicts ready for VectorStore.upsert_email_chunks.

    Thread-aware: each reply segment becomes its own chunk (or several
    if long). Subject is prepended to the latest reply for context.
    """
    body = (email.get("body_text") or "").strip()
    if not body:
        # Still create a chunk from subject alone so the mail is findable
        subj = email.get("subject", "") or ""
        if not subj:
            return []
        return [{
            "email_id":     email["id"],
            "subject":      subj,
            "sender_name":  email.get("sender_name", "") or "",
            "sender_email": email.get("sender_email", "") or "",
            "date_time":    email.get("date_time", "") or "",
            "chunk_index":  0,
            "chunk_text":   f"Subject: {subj}",
        }]

    segments = split_thread(body)
    chunks_out: list[dict] = []
    idx = 0

    for seg_i, segment in enumerate(segments):
        # Prepend subject + sender to the first (latest) segment for retrieval
        if seg_i == 0:
            subj   = email.get("subject", "") or ""
            sender = email.get("sender_name", "") or ""
            prefix_parts = []
            if subj:   prefix_parts.append(f"Subject: {subj}")
            if sender: prefix_parts.append(f"From: {sender}")
            if prefix_parts:
                segment = "\n".join(prefix_parts) + "\n\n" + segment

        pieces = chunk_text(segment, target_tokens=target_tokens)
        for piece in pieces:
            chunks_out.append({
                "email_id":     email["id"],
                "subject":      email.get("subject", "") or "",
                "sender_name":  email.get("sender_name", "") or "",
                "sender_email": email.get("sender_email", "") or "",
                "date_time":    email.get("date_time", "") or "",
                "chunk_index":  idx,
                "chunk_text":   piece,
            })
            idx += 1

    return chunks_out


# ─── High-level: attachment text → chunks ─────────────────────────────────────

def chunk_attachment(att: dict, extracted_text: str,
                     target_tokens: int = 500) -> list[dict]:
    """
    att must have: email_id, id (attachment_id), filename, subject (of mail),
    sender_name, sender_email, date_time.

    modality defaults to "doc". For images, caller should set modality='image'
    and pass the VLM-generated summary as extracted_text.
    """
    pieces = chunk_text(extracted_text or "", target_tokens=target_tokens)
    if not pieces:
        return []

    # Prepend filename to first chunk for retrieval
    if pieces:
        pieces[0] = f"Document: {att.get('filename', '')}\n\n{pieces[0]}"

    out = []
    for i, p in enumerate(pieces):
        out.append({
            "email_id":      att["email_id"],
            "attachment_id": att.get("id", "") or "",
            "filename":      att.get("filename", "") or "",
            "subject":       att.get("subject", "") or "",
            "sender_name":   att.get("sender_name", "") or "",
            "sender_email":  att.get("sender_email", "") or "",
            "date_time":     att.get("date_time", "") or "",
            "modality":      att.get("modality", "doc"),
            "chunk_index":   i,
            "chunk_text":    p,
        })
    return out


# ─── Smoke test ────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    sample = """Hi team,

The Q3 budget is approved. Please proceed with the vendor selection.

Best,
Rajesh

On Wed, Apr 8, 2026 at 10:30 AM Narasimha <n@dcil.com> wrote:
> I'm worried about the timeline. Can we discuss?
>
> On Tue, Apr 7 at 14:00, Gee <g@dcil.com> wrote:
> > What's the status of the Hualapai project?
"""
    segs = split_thread(sample)
    print(f"Thread split into {len(segs)} segments:")
    for i, s in enumerate(segs):
        print(f"  [{i}] ({count_tokens(s)} tokens) {s[:60]}...")

    email = {
        "id": "e1", "subject": "Q3 budget",
        "sender_name": "Rajesh", "sender_email": "r@dcil.com",
        "date_time": "2026-04-09T09:00:00",
        "body_text": sample,
    }
    chunks = chunk_email(email)
    print(f"\nEmail → {len(chunks)} chunks")
    for c in chunks:
        print(f"  idx={c['chunk_index']}: {c['chunk_text'][:70]}...")
