"""
pst_processor.py  —  DCIL Mail KG  —  PST File Processor
==========================================================
Extracts emails and attachments from Outlook .pst files.

Primary library: pypff (via libpff-python)
Fallback:        readpst command-line tool

Install:
    pip install libpff-python          # primary
    sudo apt-get install pst-utils     # fallback (readpst)
"""

import os
import re
import uuid
import base64
import tempfile
import subprocess
import email
import mailbox
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional
import logging

log = logging.getLogger("pst_processor")


# ══════════════════════════════════════════════════════════════
#  RESULT STRUCTURE
# ══════════════════════════════════════════════════════════════

def _empty_email() -> dict:
    return {
        "id":               str(uuid.uuid4()),
        "messageId":        "",
        "conversationId":   "",
        "subject":          "(no subject)",
        "senderName":       "",
        "senderEmail":      "",
        "dateTime":         "",
        "dateDisplay":      "",
        "bodyText":         "",
        "bodyPreview":      "",
        "folder":           "PST",
        "attachmentCount":  0,
        "attachmentNames":  [],
        "attachments":      [],      # [{name, data_b64, size}]
        "to":               [],
        "cc":               [],
    }


# ══════════════════════════════════════════════════════════════
#  PRIMARY: pypff / libpff-python
# ══════════════════════════════════════════════════════════════

def _try_pypff(pst_path: str, progress_cb=None) -> Optional[List[dict]]:
    """Extract emails using pypff (libpff-python)."""
    try:
        import pypff
    except ImportError:
        log.info("[PST] pypff not available, trying fallback")
        return None

    try:
        pff = pypff.file()
        pff.open(pst_path)
        root = pff.get_root_folder()
        emails = []
        _walk_pypff_folder(root, emails, progress_cb)
        pff.close()
        log.info(f"[PST] pypff extracted {len(emails)} emails")
        return emails
    except Exception as e:
        log.warning(f"[PST] pypff failed: {e}")
        return None


def _walk_pypff_folder(folder, results: list, progress_cb=None, folder_name: str = ""):
    """Recursively walk pypff folder tree."""
    try:
        fname = folder.name or folder_name or "PST"
    except Exception:
        fname = folder_name or "PST"

    # Process messages in this folder
    try:
        n_msg = folder.number_of_sub_messages
    except Exception:
        n_msg = 0

    for i in range(n_msg):
        try:
            msg = folder.get_sub_message(i)
            em  = _pypff_message_to_dict(msg, fname)
            if em:
                results.append(em)
                if progress_cb:
                    progress_cb(len(results))
        except Exception as e:
            log.debug(f"[PST] message {i} error: {e}")

    # Recurse into sub-folders
    try:
        n_sub = folder.number_of_sub_folders
    except Exception:
        n_sub = 0

    for i in range(n_sub):
        try:
            sub = folder.get_sub_folder(i)
            _walk_pypff_folder(sub, results, progress_cb, fname)
        except Exception as e:
            log.debug(f"[PST] subfolder {i} error: {e}")


def _pypff_message_to_dict(msg, folder_name: str) -> Optional[dict]:
    """Convert a pypff message object to our email dict format."""
    try:
        em = _empty_email()
        em["folder"] = folder_name

        # Subject
        try:
            em["subject"] = (msg.subject or "(no subject)").strip()
        except Exception:
            pass

        # Sender
        try:
            em["senderName"]  = (msg.sender_name or "").strip()
            em["senderEmail"] = (msg.sender_email_address or "").strip()
        except Exception:
            pass

        # Date
        try:
            dt = msg.client_submit_time or msg.delivery_time
            if dt:
                if hasattr(dt, "isoformat"):
                    em["dateTime"]    = dt.isoformat()
                    em["dateDisplay"] = em["dateTime"][:10]
                else:
                    em["dateTime"] = str(dt)
        except Exception:
            pass

        # Message ID
        try:
            em["messageId"] = (msg.internet_message_id or "").strip()
        except Exception:
            pass

        # Body — prefer plain text, fall back to HTML stripped
        try:
            body = ""
            try:
                body = (msg.plain_text_body or b"").decode("utf-8", errors="replace")
            except Exception:
                pass
            if not body.strip():
                try:
                    html = (msg.html_body or b"").decode("utf-8", errors="replace")
                    body = re.sub(r"<[^>]+>", " ", html)
                    body = re.sub(r"\s+", " ", body).strip()
                except Exception:
                    pass
            em["bodyText"]    = body[:4000]
            em["bodyPreview"] = body[:300]
        except Exception:
            pass

        # Recipients
        try:
            n_rec = msg.number_of_recipients
            for ri in range(n_rec):
                rec   = msg.get_recipient(ri)
                entry = {
                    "name":  (rec.display_name or "").strip(),
                    "email": (rec.email_address or "").strip(),
                }
                rec_type = getattr(rec, "type", 1)
                if rec_type == 2:
                    em["cc"].append(entry)
                else:
                    em["to"].append(entry)
        except Exception:
            pass

        # Attachments
        try:
            n_att = msg.number_of_attachments
            for ai in range(n_att):
                att      = msg.get_attachment(ai)
                filename = ""
                try:
                    filename = (att.name or att.long_filename or "").strip()
                except Exception:
                    pass
                if not filename:
                    filename = f"attachment_{ai+1}"

                # Skip inline images with no real name
                if filename.startswith("~") or not filename:
                    continue

                data_b64 = ""
                size     = 0
                try:
                    raw      = att.read_buffer(att.size)
                    size     = len(raw)
                    data_b64 = base64.b64encode(raw).decode()
                except Exception:
                    pass

                em["attachments"].append({
                    "name":     filename,
                    "data_b64": data_b64,
                    "size":     size,
                })
                em["attachmentNames"].append(filename)

            em["attachmentCount"] = len(em["attachments"])
        except Exception:
            pass

        # Skip completely empty messages
        if not em["bodyText"].strip() and not em["subject"].strip():
            return None

        return em

    except Exception as e:
        log.debug(f"[PST] message parse error: {e}")
        return None


# ══════════════════════════════════════════════════════════════
#  FALLBACK: readpst command → mbox → parse
# ══════════════════════════════════════════════════════════════

def _try_readpst(pst_path: str, progress_cb=None) -> Optional[List[dict]]:
    """Extract emails using readpst (pst-utils). Converts to mbox then parses."""
    if not _readpst_available():
        log.warning("[PST] readpst not found. Install: sudo apt-get install pst-utils")
        return None

    try:
        with tempfile.TemporaryDirectory() as tmpdir:
            # Run readpst: -M = one file per message, -o = output dir
            result = subprocess.run(
                ["readpst", "-M", "-o", tmpdir, pst_path],
                capture_output=True, text=True, timeout=300
            )
            if result.returncode != 0:
                log.warning(f"[PST] readpst failed: {result.stderr[:200]}")
                # Try alternative: dump all to single mbox
                result2 = subprocess.run(
                    ["readpst", "-o", tmpdir, pst_path],
                    capture_output=True, text=True, timeout=300
                )

            emails = []
            # Parse .eml files (one per message mode)
            for eml_path in Path(tmpdir).rglob("*.eml"):
                folder = eml_path.parent.name
                try:
                    with open(eml_path, "rb") as f:
                        msg = email.message_from_bytes(f.read())
                    em = _stdlib_email_to_dict(msg, folder)
                    if em:
                        emails.append(em)
                        if progress_cb:
                            progress_cb(len(emails))
                except Exception as e:
                    log.debug(f"[PST] eml parse error: {e}")

            # Also check for mbox files
            if not emails:
                for mbox_path in Path(tmpdir).rglob("*.mbox"):
                    folder = mbox_path.stem
                    try:
                        mbox = mailbox.mbox(str(mbox_path))
                        for msg in mbox:
                            em = _stdlib_email_to_dict(msg, folder)
                            if em:
                                emails.append(em)
                                if progress_cb:
                                    progress_cb(len(emails))
                    except Exception as e:
                        log.debug(f"[PST] mbox parse error: {e}")

            log.info(f"[PST] readpst extracted {len(emails)} emails")
            return emails if emails else None

    except subprocess.TimeoutExpired:
        log.warning("[PST] readpst timed out")
        return None
    except Exception as e:
        log.warning(f"[PST] readpst fallback failed: {e}")
        return None


def _readpst_available() -> bool:
    try:
        result = subprocess.run(["readpst", "--version"],
                                capture_output=True, timeout=5)
        return result.returncode == 0
    except Exception:
        return False


def _stdlib_email_to_dict(msg, folder_name: str) -> Optional[dict]:
    """Convert a Python stdlib email.message object to our dict format."""
    try:
        em = _empty_email()
        em["folder"] = folder_name

        em["subject"] = _decode_header_str(msg.get("Subject", "(no subject)"))
        em["messageId"] = (msg.get("Message-ID") or "").strip()

        # Sender
        from_raw = msg.get("From", "")
        name, addr = email.utils.parseaddr(from_raw)
        em["senderName"]  = _decode_header_str(name)
        em["senderEmail"] = addr.lower().strip()

        # Date
        date_str = msg.get("Date", "")
        if date_str:
            try:
                parsed = email.utils.parsedate_to_datetime(date_str)
                em["dateTime"]    = parsed.isoformat()
                em["dateDisplay"] = em["dateTime"][:10]
            except Exception:
                em["dateTime"] = date_str

        # Recipients
        for hdr, kind in [("To", "to"), ("CC", "cc")]:
            raw = msg.get(hdr, "")
            if raw:
                for name_r, addr_r in email.utils.getaddresses([raw]):
                    if addr_r:
                        em[kind].append({
                            "name":  _decode_header_str(name_r),
                            "email": addr_r.lower().strip(),
                        })

        # Body and attachments
        body_parts = []
        for part in msg.walk():
            ct    = part.get_content_type()
            disp  = str(part.get("Content-Disposition") or "")
            fname = part.get_filename()

            if fname:
                fname = _decode_header_str(fname)
                try:
                    payload  = part.get_payload(decode=True) or b""
                    data_b64 = base64.b64encode(payload).decode()
                    em["attachments"].append({
                        "name":     fname,
                        "data_b64": data_b64,
                        "size":     len(payload),
                    })
                    em["attachmentNames"].append(fname)
                except Exception:
                    em["attachmentNames"].append(fname)
            elif ct == "text/plain" and "attachment" not in disp:
                try:
                    charset = part.get_content_charset() or "utf-8"
                    text    = (part.get_payload(decode=True) or b"").decode(
                                charset, errors="replace")
                    body_parts.append(text)
                except Exception:
                    pass
            elif ct == "text/html" and not body_parts:
                try:
                    charset = part.get_content_charset() or "utf-8"
                    html    = (part.get_payload(decode=True) or b"").decode(
                                charset, errors="replace")
                    text    = re.sub(r"<[^>]+>", " ", html)
                    text    = re.sub(r"\s+", " ", text).strip()
                    body_parts.append(text)
                except Exception:
                    pass

        body = "\n".join(body_parts)
        em["bodyText"]         = body[:4000]
        em["bodyPreview"]      = body[:300]
        em["attachmentCount"]  = len(em["attachments"])

        if not em["bodyText"].strip() and not em["subject"].strip():
            return None

        return em
    except Exception as e:
        log.debug(f"[PST] stdlib email parse error: {e}")
        return None


def _decode_header_str(value: str) -> str:
    """Decode RFC2047 encoded email headers."""
    if not value:
        return ""
    try:
        parts  = email.header.decode_header(value)
        decoded = []
        for part, charset in parts:
            if isinstance(part, bytes):
                decoded.append(part.decode(charset or "utf-8", errors="replace"))
            else:
                decoded.append(str(part))
        return "".join(decoded).strip()
    except Exception:
        return str(value).strip()


# ══════════════════════════════════════════════════════════════
#  PUBLIC INTERFACE
# ══════════════════════════════════════════════════════════════

def extract_emails_from_pst(pst_path: str, progress_cb=None) -> List[dict]:
    """
    Main entry point. Tries pypff first, falls back to readpst.
    Returns list of email dicts in the same format as the Windows agent.

    progress_cb(count: int) is called as emails are extracted.
    """
    log.info(f"[PST] Opening: {pst_path}")

    # Try primary method
    result = _try_pypff(pst_path, progress_cb)
    if result is not None:
        return result

    # Try fallback
    result = _try_readpst(pst_path, progress_cb)
    if result is not None:
        return result

    raise RuntimeError(
        "Could not read PST file. Install pypff or readpst:\n"
        "  pip install libpff-python\n"
        "  OR: sudo apt-get install pst-utils"
    )


def check_pst_support() -> dict:
    """Check which PST reading methods are available."""
    status = {"pypff": False, "readpst": False, "ready": False}
    try:
        import pypff  # noqa
        status["pypff"] = True
        status["ready"] = True
    except ImportError:
        pass

    if _readpst_available():
        status["readpst"] = True
        status["ready"]   = True

    return status
