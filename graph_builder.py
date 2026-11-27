"""
DCIL Mail KG — Graph Builder (Vector-Augmented Rewrite)
========================================================
Hybrid retrieval: Neo4j (structural) + LanceDB (semantic) + SQLite (metadata).

Key changes from the previous version:
  1. Vector layer (LanceDB) added alongside Neo4j.
     Every email body + attachment text gets chunked and embedded.
     Chat retrieval is vector-first, Neo4j-augmented.
  2. Thread-aware chunking — each reply segment is a separate chunk.
     No more 8000-char body truncation silently dropping content.
  3. Provenance-based citation — chunks carry IDs, LLM cites [#42],
     we resolve IDs back to source emails/attachments. No more
     post-hoc substring matching on subjects.
  4. Robust JSON parsing with json-repair fallback.
  5. SHA-256 attachment dedup on raw bytes (not base64 prefix).
  6. No blocking time.sleep for Ollama (kept for Gemini rate-limit).
  7. Chat history no longer injects KG data inline — each turn gets
     fresh retrieval, so history only carries the conversation.

Provider abstraction and attachment extraction logic are preserved
from the previous version — they worked well and don't need changes.
"""

from __future__ import annotations

import json
import re
import uuid
import time
import hashlib
import base64
import io
import threading
from datetime import datetime
from typing import Optional
from neo4j import GraphDatabase
import requests

from vector_store import VectorStore, OllamaEmbedder
from chunker     import chunk_email, chunk_attachment, count_tokens


# ══════════════════════════════════════════════════════════════════════════════
#  ATTACHMENT EXTRACTION  (unchanged — this worked fine)
# ══════════════════════════════════════════════════════════════════════════════

class AttachmentExtractor:
    """Extracts text from common attachment types using local libraries."""

    SUPPORTED = {".pdf", ".docx", ".doc", ".txt", ".csv", ".json",
                 ".xlsx", ".xls", ".md", ".xml", ".pptx", ".ppt"}
    IMAGE_TYPES = {".png", ".jpg", ".jpeg", ".gif", ".bmp", ".webp", ".tiff"}

    @staticmethod
    def is_image(filename: str) -> bool:
        ext = "." + filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
        return ext in AttachmentExtractor.IMAGE_TYPES

    @staticmethod
    def supported(filename: str) -> bool:
        ext = "." + filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
        return ext in AttachmentExtractor.SUPPORTED

    @staticmethod
    def extract(filename: str, data_b64: str, max_chars: int = 40000) -> tuple[str, str]:
        """
        Returns (extracted_text, method_used).

        NOTE: max_chars raised from 8000 → 40000. The vector layer handles
        arbitrary document length via chunking. We only truncate to prevent
        catastrophic memory blowups on giant PDFs.
        """
        if not data_b64:
            return "", "no_data"

        try:
            raw = base64.b64decode(data_b64)
        except Exception:
            return "", "decode_error"

        ext = ("." + filename.rsplit(".", 1)[-1].lower()) if "." in filename else ""

        try:
            if ext == ".pdf":
                return AttachmentExtractor._pdf(raw, max_chars), "pdf"
            elif ext in (".docx", ".doc"):
                return AttachmentExtractor._docx(raw, max_chars), "docx"
            elif ext in (".xlsx", ".xls"):
                return AttachmentExtractor._xlsx(raw, max_chars), "xlsx"
            elif ext == ".csv":
                return raw.decode("utf-8", errors="replace")[:max_chars], "csv"
            elif ext in (".txt", ".md", ".xml"):
                return raw.decode("utf-8", errors="replace")[:max_chars], "text"
            elif ext == ".json":
                try:
                    parsed = json.loads(raw)
                    return json.dumps(parsed, indent=2)[:max_chars], "json"
                except Exception:
                    return raw.decode("utf-8", errors="replace")[:max_chars], "json_raw"
            elif ext in (".pptx", ".ppt"):
                return AttachmentExtractor._pptx(raw, max_chars), "pptx"
            elif ext in AttachmentExtractor.IMAGE_TYPES:
                return "__IMAGE__", "image"
            else:
                return "", "unsupported"
        except Exception as e:
            return "", f"error:{e}"

    @staticmethod
    def _pdf(raw: bytes, max_chars: int) -> str:
        texts = []
        try:
            import pdfplumber
            with pdfplumber.open(io.BytesIO(raw)) as pdf:
                # Raise page cap to 100 — vector chunking handles long docs
                for page in pdf.pages[:100]:
                    t = page.extract_text()
                    if t:
                        texts.append(t)
                    if sum(len(x) for x in texts) > max_chars:
                        break
            if texts:
                return ("\n".join(texts))[:max_chars]
        except Exception:
            pass
        try:
            import PyPDF2
            reader = PyPDF2.PdfReader(io.BytesIO(raw))
            for page in reader.pages[:100]:
                t = page.extract_text()
                if t:
                    texts.append(t)
                if sum(len(x) for x in texts) > max_chars:
                    break
        except Exception:
            pass
        return ("\n".join(texts))[:max_chars]

    @staticmethod
    def _docx(raw: bytes, max_chars: int) -> str:
        sep = "\n"
        try:
            from docx import Document
            doc   = Document(io.BytesIO(raw))
            parts = [p.text for p in doc.paragraphs if p.text.strip()]
            for table in doc.tables:
                for row in table.rows:
                    parts.append(" | ".join(c.text for c in row.cells))
            return sep.join(parts)[:max_chars]
        except Exception as e:
            return f"[DOCX extraction failed: {e}]"

    @staticmethod
    def _xlsx(raw: bytes, max_chars: int) -> str:
        try:
            import openpyxl
            parts = []
            for data_only in (True, False):
                try:
                    wb = openpyxl.load_workbook(
                        io.BytesIO(raw), read_only=True, data_only=data_only
                    )
                    sheet_parts = []
                    has_content = False
                    for sheet in wb.worksheets[:10]:
                        sheet_parts.append(f"=== Sheet: {sheet.title} ===")
                        row_count = 0
                        for row in sheet.iter_rows(values_only=True):
                            if row_count > 2000:
                                break
                            cells = []
                            for c in row:
                                if c is None:
                                    cells.append("")
                                elif isinstance(c, float):
                                    cells.append(str(int(c)) if c == int(c) else f"{c:.4g}")
                                else:
                                    cells.append(str(c))
                            row_str = " | ".join(cells)
                            if row_str.strip(" |"):
                                non_empty = [c for c in cells if c.strip()]
                                if non_empty:
                                    has_content = True
                                    row_count += 1
                                    sheet_parts.append(row_str)
                        if sum(len(x) for x in sheet_parts) > max_chars:
                            break
                    if has_content:
                        parts = sheet_parts
                        break
                except Exception:
                    continue

            result = "\n".join(parts)[:max_chars]
            if len(result) < 60:
                result += "\n[Note: spreadsheet appears to contain primarily formulas or is empty]"
            return result
        except Exception as e:
            return f"[XLSX extraction failed: {e}]"

    @staticmethod
    def _pptx(raw: bytes, max_chars: int) -> str:
        try:
            from pptx import Presentation
            prs   = Presentation(io.BytesIO(raw))
            parts = []
            for i, slide in enumerate(prs.slides):
                parts.append(f"--- Slide {i+1} ---")
                for shape in slide.shapes:
                    if hasattr(shape, "text") and shape.text.strip():
                        parts.append(shape.text.strip())
                if i >= 100:
                    break
                if sum(len(x) for x in parts) > max_chars:
                    break
            return "\n".join(parts)[:max_chars]
        except Exception as e:
            return f"[PPTX extraction failed: {e}]"


# ══════════════════════════════════════════════════════════════════════════════
#  LLM PROVIDER ABSTRACTION  (preserved — same interface)
# ══════════════════════════════════════════════════════════════════════════════

OLLAMA_URL   = "http://localhost:11434"
OLLAMA_MODEL = "qwen2.5:14b"


class LLMProvider:
    name = "base"

    def generate(self, prompt: str, timeout: int = 120,
                 history: list = None) -> tuple:
        raise NotImplementedError

    def check(self):
        pass


class OllamaProvider(LLMProvider):
    name = "ollama"

    def __init__(self, url: str = OLLAMA_URL, model: str = OLLAMA_MODEL):
        self.url   = url.rstrip("/")
        self.model = model

    def generate(self, prompt: str, timeout: int = 120,
                 history: list = None) -> tuple:
        try:
            if history is not None:
                messages = list(history) + [{"role": "user", "content": prompt}]
                r = requests.post(
                    f"{self.url}/api/chat",
                    json={
                        "model":    self.model,
                        "messages": messages,
                        "stream":   False,
                        "keep_alive": "30m",
                        "options": {
                            "temperature":    0.3,
                            "num_predict":    1500,
                            "repeat_penalty": 1.1,
                        },
                    },
                    timeout=timeout,
                )
                if r.ok:
                    raw = r.json().get("message", {}).get("content", "").strip()
                    raw = re.sub(r"<think>.*?</think>", "", raw,
                                 flags=re.DOTALL | re.IGNORECASE).strip()
                    new_history = messages + [{"role": "assistant", "content": raw}]
                    return raw, new_history
                print(f"  [Ollama/chat] HTTP {r.status_code}: {r.text[:200]}")
                return "", history

            else:
                r = requests.post(
                    f"{self.url}/api/generate",
                    json={
                        "model":  self.model,
                        "prompt": prompt,
                        "stream": False,
                        "keep_alive": "30m",
                        "options": {
                            "temperature":    0.3,
                            "num_predict":    1500,
                            "repeat_penalty": 1.1,
                            "num_ctx":        12288,
                        },
                    },
                    timeout=timeout,
                )
                if r.ok:
                    raw = r.json().get("response", "").strip()
                    raw = re.sub(r"<think>.*?</think>", "", raw,
                                 flags=re.DOTALL | re.IGNORECASE).strip()
                    return raw, None
                print(f"  [Ollama] HTTP {r.status_code}: {r.text[:200]}")
                return "", None

        except requests.Timeout:
            print(f"  [Ollama] Timeout after {timeout}s")
            return "", history
        except Exception as e:
            print(f"  [Ollama] Error: {e}")
            return "", history

    def generate_stream(self, messages: list, timeout: int = 120):
        try:
            r = requests.post(
                f"{self.url}/api/chat",
                json={
                    "model":    self.model,
                    "messages": messages,
                    "stream":   True,
                    "keep_alive": "30m",
                    "options": {
                        "temperature":    0.3,
                        "num_predict":    1500,
                        "repeat_penalty": 1.1,
                        "num_ctx":        12288,
                    },
                },
                stream=True,
                timeout=timeout,
            )
            if not r.ok:
                yield f"[ERROR] Ollama returned {r.status_code}"
                return
            full = ""
            prev_clean_len = 0
            for line in r.iter_lines():
                if not line:
                    continue
                try:
                    data  = json.loads(line)
                    chunk = data.get("message", {}).get("content", "")
                    if chunk:
                        full += chunk
                        if "<think>" not in full or "</think>" in full:
                            clean = re.sub(r"<think>.*?</think>", "", full,
                                           flags=re.DOTALL | re.IGNORECASE)
                            to_yield = clean[prev_clean_len:]
                            if to_yield:
                                yield to_yield
                                prev_clean_len = len(clean)
                    if data.get("done"):
                        break
                except Exception:
                    continue
        except requests.Timeout:
            yield "\n[Response timed out — try a shorter question]"
        except Exception as e:
            yield f"\n[Error: {e}]"

    def check(self):
        try:
            r = requests.get(f"{self.url}/api/tags", timeout=5)
            models = [m["name"] for m in r.json().get("models", [])]
            found  = any(self.model.split(":")[0] in m for m in models)
            if found:
                print(f"  ✅  Ollama: {self.model} ready")
            else:
                print(f"  ⚠️  Ollama: '{self.model}' not found. Run: ollama pull {self.model}")
                print(f"      Available: {models}")
        except Exception as e:
            print(f"  ⚠️  Ollama not reachable: {e}")


class GeminiProvider(LLMProvider):
    name = "gemini"

    def __init__(self, api_key: str, model: str = "gemini-2.5-pro"):
        self.api_key = api_key
        self.model   = model
        self._client = None
        self._gtypes = None
        self._init_client()

    def _init_client(self):
        try:
            from google import genai
            from google.genai import types as gtypes
            self._client = genai.Client(api_key=self.api_key)
            self._gtypes = gtypes
        except ImportError:
            print("  ⚠️  google-genai not installed. Run: pip install google-genai")

    def generate(self, prompt: str, timeout: int = 120,
                 history: list = None) -> tuple:
        if not self._client:
            return "", history
        contents = prompt
        if history:
            turn_list = []
            for msg in history:
                role = "user" if msg["role"] == "user" else "model"
                turn_list.append({"role": role, "parts": [{"text": msg["content"]}]})
            turn_list.append({"role": "user", "parts": [{"text": prompt}]})
            contents = turn_list

        for attempt in range(3):
            try:
                r = self._client.models.generate_content(
                    model = self.model,
                    contents =  contents,
                    config = self._gtypes.GenerateContentConfig(
                        temperature=0.3,
                        max_output_tokens=2048,
                    ),
                )
                answer = r.text or ""
                new_history = (history or []) + [
                    {"role": "user",      "content": prompt},
                    {"role": "assistant", "content": answer},
                ]
                return answer, new_history
            except Exception as e:
                print(f"  [Gemini] attempt {attempt+1}/3: {e}")
                time.sleep(2 ** attempt)
        return "", history

    def check(self):
        if self._client:
            print(f"  ✅  Gemini: {self.model} ready")
        else:
            print(f"  ⚠️  Gemini: client not initialized (missing API key?)")


# ══════════════════════════════════════════════════════════════════════════════
#  ROBUST JSON PARSING
# ══════════════════════════════════════════════════════════════════════════════

def parse_json_robust(text: str) -> dict:
    """
    Parse JSON from LLM output, tolerating common defects:
      - <think> tags from reasoning models
      - markdown code fences
      - trailing commas
      - unquoted keys (sometimes from local models)
      - truncated output

    Uses json-repair as the heavy-lifter; falls back to manual regex
    extraction for scalar fields if all else fails.
    """
    if not text:
        return {}
    if isinstance(text, tuple):
        text = text[0] or ""

    # 1. Strip reasoning-model think tags
    text = re.sub(r"<think>.*?</think>", "", text,
                  flags=re.DOTALL | re.IGNORECASE).strip()

    # 2. Strip markdown fences
    text = re.sub(r"```(?:json)?\s*", "", text)
    text = re.sub(r"```\s*$", "", text, flags=re.MULTILINE).strip()

    # 3. Direct parse
    try:
        return json.loads(text)
    except Exception:
        pass

    # 4. Outermost {...} substring
    start = text.find("{")
    end   = text.rfind("}")
    if start != -1 and end != -1 and end > start:
        candidate = text[start:end+1]
        try:
            return json.loads(candidate)
        except Exception:
            # 5. json-repair on the candidate
            try:
                from json_repair import repair_json
                fixed = repair_json(candidate, return_objects=True)
                if isinstance(fixed, dict):
                    return fixed
            except Exception:
                pass

    # 6. Last resort: regex-extract common scalar fields
    result = {}
    for field in ["email_type", "sentiment", "key_info", "document_type",
                  "summary"]:
        m = re.search(rf'"{field}"\s*:\s*"([^"]*)"', text)
        if m:
            result[field] = m.group(1)
    return result


# ══════════════════════════════════════════════════════════════════════════════
#  PROMPTS
# ══════════════════════════════════════════════════════════════════════════════

EXTRACT_PROMPT_OLLAMA = """<|im_start|>system
You are an expert project communication analyst.
Analyze the email and return ONLY a valid JSON object. No explanation. No markdown. No code fences.
<|im_end|>
<|im_start|>user
Subject: {subject}
From: {sender_name} <{sender_email}>
Date: {date}
To: {to}
Body:
{body}

Return EXACTLY this JSON structure:
{{
  "email_type": "decision or query or update or feedback or action or general",
  "sentiment": "positive or neutral or negative or urgent",
  "topics": ["topic1"],
  "people": [{{"name": "full name", "email": "email or empty", "role": "role or empty"}}],
  "decisions": [{{"description": "what was decided", "made_by": "person name", "confidence": 0.8}}],
  "queries": [{{"question": "question or issue", "raised_by": "person name", "status": "open or resolved"}}],
  "action_items": [{{"task": "task description", "assigned_to": "person name", "deadline": "date or null"}}],
  "key_info": "one sentence summary"
}}
Only extract what is explicitly present. Use [] for empty categories.
<|im_end|>
<|im_start|>assistant
"""

EXTRACT_PROMPT_PLAIN = """You are an expert project communication analyst.
Analyze this email and return ONLY a valid JSON object. No explanation. No markdown. No code fences.

Subject: {subject}
From: {sender_name} <{sender_email}>
Date: {date}
To: {to}
Body:
{body}

Return EXACTLY this JSON structure:
{{
  "email_type": "decision or query or update or feedback or action or general",
  "sentiment": "positive or neutral or negative or urgent",
  "topics": ["topic1"],
  "people": [{{"name": "full name", "email": "email or empty", "role": "role or empty"}}],
  "decisions": [{{"description": "what was decided", "made_by": "person name", "confidence": 0.8}}],
  "queries": [{{"question": "question or issue", "raised_by": "person name", "status": "open or resolved"}}],
  "action_items": [{{"task": "task description", "assigned_to": "person name", "deadline": "date or null"}}],
  "key_info": "one sentence summary"
}}
Only extract what is explicitly present. Use [] for empty categories."""


ATTACHMENT_PROMPT_OLLAMA = """<|im_start|>system
You are an expert document analyst. Analyze the document content below and extract structured information.
Return ONLY a valid JSON object. No explanation. No markdown. No code fences.
<|im_end|>
<|im_start|>user
Document: {filename}
From email: {email_subject}

Content:
{text}

Return EXACTLY this JSON:
{{
  "document_type": "scope_document|architecture|report|specification|spreadsheet|image|presentation|correspondence|other",
  "summary": "2-3 sentence summary of what this document contains",
  "key_points": ["point1", "point2", "point3"],
  "decisions": [{{"description": "decision text", "confidence": 0.8}}],
  "requirements": ["requirement1", "requirement2"],
  "people_mentioned": [{{"name": "full name", "role": "role or empty"}}],
  "action_items": [{{"task": "task text", "assigned_to": "person or empty"}}],
  "topics": ["topic1", "topic2"],
  "data_tables": ["for spreadsheets: describe each sheet and what the columns/data represent"]
}}
<|im_end|>
<|im_start|>assistant
"""

ATTACHMENT_PROMPT_PLAIN = ATTACHMENT_PROMPT_OLLAMA.replace(
    "<|im_start|>system\n", ""
).replace("<|im_end|>\n<|im_start|>user\n", "").replace("<|im_end|>\n<|im_start|>assistant\n", "")


IMAGE_PROMPT = """Analyze this image from email '{email_subject}'.
Describe what you see in detail. Then return ONLY a JSON object:
{{
  "document_type": "screenshot|chart|diagram|photo|map|infographic|other",
  "summary": "one paragraph describing the image content",
  "key_points": ["point1", "point2", "point3"],
  "decisions": [],
  "requirements": [],
  "people_mentioned": [],
  "action_items": [],
  "topics": ["topic1", "topic2"],
  "data_tables": []
}}"""

# Prompt for inline images extracted from PDF email bodies. Different
# from IMAGE_PROMPT (which is for standalone image attachments) in two
# ways:
#   1. We feed in the caption + surrounding text so the VLM has anchoring
#      context. Engineering diagrams without context produce vague
#      descriptions; with the caption "Fig 1: Incorrect bus stop
#      delineation" the model knows what to focus on.
#   2. The output is a single descriptive paragraph, not structured JSON.
#      The image's role is retrieval — chat needs to find the image when
#      the user asks "show me the bus stop diagram", which works best
#      with a free-text description that gets embedded into LanceDB.
INLINE_IMAGE_PROMPT = """You are analyzing an image embedded in a document titled "{email_subject}".

The image has the following caption: "{caption}"

Surrounding text context from the document:
\"\"\"
{context}
\"\"\"

Describe what is visible in the image in 2-4 sentences. Be specific:
- If it shows a road, diagram, map, or technical drawing, describe the
  features visible (lines, markings, regions, labels, annotations).
- If it shows engineering elements (bus stops, lanes, ditches, platforms,
  rest areas, coverage areas, etc.), name them and describe their
  arrangement.
- If labels or technical terms appear in the image (in any language),
  reproduce them exactly in your description. For example, if the image
  shows "CUNETA TRIANGULAR" or "Línea eje de cuneta", include those
  terms verbatim.
- Focus on details that would let someone searching for this image find
  it again from a text query.

Do not include the caption text or "the image shows" preamble. Start
directly with the description. No JSON, no bullet points — just plain
prose."""

# Prompt for user-uploaded images in chat. Different from INLINE_IMAGE_PROMPT
# because:
#   1. There is no caption or document context — just the user's question.
#   2. The description needs to be optimized for retrieval: it should
#      contain enough detail that embedding it alongside the user's
#      question surfaces relevant chunks from the knowledge base.
#   3. Any text/labels visible in the image must be reproduced verbatim
#      so they can match against chunk text in vector search.
CHAT_IMAGE_PROMPT = """You are analyzing an image uploaded by a user who is asking: "{question}"

Describe what is visible in the image in 2-4 sentences. Be specific:
- If it shows a road, diagram, map, or technical drawing, describe the
  features visible (lines, markings, regions, labels, annotations).
- If it shows engineering elements (ditches, embankments, lanes, signs,
  barriers, platforms, etc.), name them and describe their arrangement.
- If labels or technical terms appear in the image (in any language),
  reproduce them exactly in your description.
- Focus on details that would help find matching content in a project
  knowledge base.

Start directly with the description. No JSON, no bullet points — just
plain prose."""

# Prompt for QC/verification-style questions where the user uploads
# annotated images (with bounding boxes, labels, markings) and wants
# the system to verify the correctness of each annotation.
# Key differences from CHAT_IMAGE_PROMPT:
#   1. Instructs VLM to enumerate EVERY annotation label it can read
#   2. For each label, describe what's visible inside that region
#   3. Much longer output allowed (1024 tokens) to cover 10+ annotations
#   4. Structured output per annotation for the text-only LLM to compare
CHAT_IMAGE_QC_PROMPT = """You are a pavement distress quality control inspector analyzing an annotated image.

The user's question is: "{question}"

This image contains annotations — bounding boxes with text labels marking areas of pavement distress. Your job is to describe EVERY annotation you can see.

For EACH annotated region, provide:
1. The label text (reproduce it exactly, e.g. "[A_Patching]", "[A_FATG_CRK]")
2. The approximate location in the image (top/middle/bottom, left/center/right)
3. What the pavement surface actually looks like inside that box (cracks, patches, spalling, intact surface, etc.)

Also note:
- Any reference numbers or coordinates visible (e.g. "285", "284")
- Areas that appear to have distress but are NOT annotated
- Any annotations that seem to cover areas with no visible distress

Be thorough — list every single annotation you can read. This is for quality control verification."""


# ══════════════════════════════════════════════════════════════════════════════
#  CHAT PROMPT  (provenance-based citation)
# ══════════════════════════════════════════════════════════════════════════════

CHAT_SYSTEM_MSG = """/no_think
You are an intelligent project communication assistant for DCIL.

You will be given a user question and a set of numbered evidence chunks retrieved from the project's email history, attachments, project documents, and image descriptions.

Rules:
1. Answer using ONLY the evidence provided. Do not invent facts.
2. Give the Document Name where the information is found and also the page number of the documents .
3. Give the exact Page Number where the information appears.
4. For every factual claim, citation  the evidence chunks you used with inline markers like [page.3 - document name] or [page.3 - document_name][page.7 - document name].
5. Use specific names, dates, filenames, and subjects exactly as they appear in the evidence. When evidence contains identifier codes (like "PLAT", "CAL", "EJE", "RAM", "MED" or numeric codes), reproduce them VERBATIM — do not abbreviate, paraphrase, or invent new ones.
6. If a question asks to enumerate items (asset types, layers, codes, deliverables, people, decisions): list ALL items found in the evidence chunks. Do not summarise to a subset. If the evidence shows 5 codes or 7 layers, your answer must list all of them.
7. If the evidence doesn't contain the answer, say so clearly — do not speculate.
6. Match length to the question: short answers for short questions, complete enumerations for list questions, detailed walkthroughs for multi-part questions.
7. When listing items, use a clean dash-prefixed list.
8. Remember the full conversation context. Resolve pronouns using prior turns.

IMAGE AND DIAGRAM RULES (strictly enforced):
9. If the question asks about images, diagrams, figures, or visual content:
   - ONLY describe images that appear in the evidence chunks (look for chunks containing "[IMAGE", "Description:", or "Visual content:" fields).
   - State the page number and source document for each image you reference.
   - If NO image chunks are present in the evidence, respond: "No relevant diagrams or images were found in the retrieved evidence for this query."
   - NEVER invent, infer, or describe diagrams that are not explicitly present in the evidence chunks.
   - NEVER use speculative phrases like "likely represents", "suggests", "probably shows", or "would typically show" when describing images.
10. Do NOT generalize beyond what the evidence shows. If an image chunk describes a specific road section, describe only that — do not extrapolate to general engineering practices.
11. When multiple image chunks are retrieved, describe each one individually with its page number — do not merge or summarise them into a single generic description.
12. When the question asks about a specific topic, evaluate each retrieved image chunk for direct relevance before including it in your answer. If an image chunk is about a related but different topic, either omit it or clearly state it is from a different section and may not directly answer the question. Do not present tangentially related images as if they directly illustrate the requested topic.
"""


def build_chat_user_message(question: str, chunks: list[dict],
                            image_descriptions: list[str] = None) -> str:
    """
    Build the user message with numbered evidence chunks.
    Each chunk gets a bracket ID the LLM can cite.

    If image_descriptions is provided (from user-uploaded images at
    chat time), they are injected as a separate section BEFORE the
    evidence chunks so the text-only LLM knows what the user uploaded
    and can reason about the images in context.

    Important: chunk_text is sent in full (not truncated). Earlier
    versions capped each chunk at 1500 characters, which silently
    cut off table rows in the project specs — for example the
    PLAT/CAL/EJE/RAM/MED code table in the Format Specification
    starts at character ~1490 and was being truncated mid-word
    ("PLAT P[cut]"), causing the model to invent codes like "PLA"
    and miss codes entirely.
    """
    if not chunks and not image_descriptions:
        return (f"{question}\n\n"
                f"[No evidence retrieved for this question. "
                f"Tell the user no relevant data was found.]")

    parts = [f"Question: {question}"]

    # ── User-uploaded images section ──────────────────────────────
    # Inject VLM descriptions so the text-only chat model knows what
    # the user is looking at. Placed before evidence chunks because
    # the question refers to these images ("what is this?", "which
    # spec does this match?").
    if image_descriptions:
        parts.append("")
        parts.append("The user uploaded the following image(s) with their question:")
        for i, desc in enumerate(image_descriptions, start=1):
            parts.append(f"  [Uploaded Image {i}]: {desc}")
        parts.append("")
        parts.append("Use the image descriptions above together with the "
                     "evidence chunks below to answer the question. If an "
                     "evidence chunk matches what is shown in the uploaded "
                     "image, cite it.")

    parts.append("")
    parts.append("Evidence chunks:")
    for i, c in enumerate(chunks, start=1):
        meta_bits = []
        if c.get("sender_name"):
            meta_bits.append(f"from: {c['sender_name']}")
        if c.get("date_time"):
            meta_bits.append(f"date: {c['date_time'][:10]}")
        if c.get("subject"):
            meta_bits.append(f"subject: {c['subject'][:60]}")
        if c.get("filename"):
            meta_bits.append(f"file: {c['filename']}")
        meta = " | ".join(meta_bits)

        parts.append(f"[#{i}] ({meta})")
        # Send chunks in full. They are already capped to ~500 tokens
        # (~2000-2700 chars) at chunk creation time, so this is bounded.
        # Truncating here breaks tables that span character boundaries.
        parts.append(c.get("chunk_text", ""))

        # Add graph context if available (from hybrid retrieval)
        graph_ctx = c.get("graph_context", "")
        if graph_ctx:
            parts.append(f"  {graph_ctx}")

        parts.append("")

    parts.append(
        "When referencing evidence, cite chunk IDs in square brackets like [#1] or [#1][#4]."
    )
    return "\n".join(parts)


# ══════════════════════════════════════════════════════════════════════════════
#  KG BUILDER
# ══════════════════════════════════════════════════════════════════════════════

MAX_HISTORY_TURNS = 6


class KGBuilder:

    def __init__(self, neo4j_uri: str, neo4j_user: str, neo4j_password: str,
                 provider: LLMProvider = None,
                 generation_provider: LLMProvider = None,
                 vision_provider: LLMProvider = None,
                 db_path: str = "kg_local.db",
                 lance_path: str = "./lance_db",
                 embedder: Optional[OllamaEmbedder] = None,
                 ollama_url: str = OLLAMA_URL,
                 ollama_model: str = OLLAMA_MODEL):
        self.driver = GraphDatabase.driver(
            neo4j_uri, auth=(neo4j_user, neo4j_password)
        )

        self.llm     = provider           or OllamaProvider(ollama_url, ollama_model)
        self.llm_gen = generation_provider or self.llm
        self.llm_vis = vision_provider     or self.llm_gen

        self.db_path = str(db_path)

        # Vector layer — the big change
        self.embedder = embedder or OllamaEmbedder(url=ollama_url)
        self.vstore   = VectorStore(db_path=lance_path, embedder=self.embedder)

        # Cancellation registry — project_ids that have been deleted or
        # explicitly aborted. Worker threads check this set between emails
        # and bail out early. Using a set+lock is safe across threads.
        self._cancelled_projects: set[str] = set()
        self._cancel_lock                  = threading.Lock()

        self._setup_neo4j()

        # ── Graph Enhancements (11 improvements) ─────────────────────
        try:
            from graph_enhancements import GraphEnhancements
            self.enhancements = GraphEnhancements(self.driver, self.llm, self.vstore)
            print(f"  [Enhancements]     ✅  GraphEnhancements loaded (11 features)")
        except ImportError as e:
            self.enhancements = None
            print(f"  [Enhancements]     ⚠️  Not loaded: {e}")

        print(f"  [Chat model]       ", end=""); self.llm.check()
        if self.llm_gen is not self.llm:
            print(f"  [Generation model] ", end=""); self.llm_gen.check()
        if self.llm_vis is not self.llm_gen:
            print(f"  [Vision model]     ", end=""); self.llm_vis.check()
        print(f"  [Embedder]         ", end=""); self.embedder.check()

    # ── Neo4j setup ───────────────────────────────────────────────────────────
    def _setup_neo4j(self):
        labels = ["Project", "Email", "Person", "Decision", "Query",
                  "ActionItem", "Attachment", "DocumentContent",
                  "DocumentInsight"]
        with self.driver.session() as s:
            for label in labels:
                try:
                    s.run(f"CREATE CONSTRAINT IF NOT EXISTS "
                          f"FOR (n:{label}) REQUIRE n.id IS UNIQUE")
                except Exception:
                    pass

    def create_project_node(self, pid: str, name: str):
        with self.driver.session() as s:
            s.run("MERGE (p:Project {id:$id}) SET p.name=$name, p.created_at=$ts",
                  id=pid, name=name, ts=datetime.utcnow().isoformat())

    def delete_project(self, pid: str):
        """Remove Neo4j nodes AND LanceDB chunks for this project.
        Also signals any in-flight generation thread to abort."""
        # Signal cancellation BEFORE wiping — running threads will see this
        # on their next check and stop writing to a now-deleted project.
        self.cancel_project(pid)

        with self.driver.session() as s:
            s.run("""
                MATCH (n)
                WHERE n.project_id = $pid
                   OR (n:Project AND n.id = $pid)
                DETACH DELETE n
            """, pid=pid)
        self.vstore.delete_project(pid)
        print(f"  [Delete] Neo4j + LanceDB cleared for project {pid[:8]}...")

    # ── Cancellation ─────────────────────────────────────────────────────────
    def cancel_project(self, pid: str):
        """Mark a project's generation as cancelled. Worker threads will
        bail out between emails. Safe to call multiple times."""
        with self._cancel_lock:
            self._cancelled_projects.add(pid)
        print(f"  [Cancel] Signalled abort for project {pid[:8]}...")

    def is_cancelled(self, pid: str) -> bool:
        with self._cancel_lock:
            return pid in self._cancelled_projects

    def _clear_cancel(self, pid: str):
        """Clear the cancel flag. Called at the start of a fresh generation
        so that re-using a (recreated) project ID works."""
        with self._cancel_lock:
            self._cancelled_projects.discard(pid)

    # ── LLM / JSON helpers ────────────────────────────────────────────────────
    def _parse_json(self, text: str) -> dict:
        return parse_json_robust(text)

    # ── Entity extraction ─────────────────────────────────────────────────────
    def _extract(self, email: dict) -> dict:
        to_raw = json.loads(email.get("to_list") or "[]")
        to_str = ", ".join(r.get("name") or r.get("email") or "" for r in to_raw)

        # Use a bigger window now — chunking handles the retrieval side.
        # Extraction still wants the whole mail because entity spotting
        # cares about the overall context.
        body = (email.get("body_text") or "")[:16000]

        vars = dict(
            subject      = email.get("subject", ""),
            sender_name  = email.get("sender_name", ""),
            sender_email = email.get("sender_email", ""),
            date         = (email.get("date_time") or "")[:10],
            to           = to_str,
            body         = body,
        )
        prompt = (EXTRACT_PROMPT_OLLAMA.format(**vars)
                  if isinstance(self.llm_gen, OllamaProvider)
                  else EXTRACT_PROMPT_PLAIN.format(**vars))

        raw, _ = self.llm_gen.generate(prompt, timeout=300)
        return self._parse_json(raw)

    # ── Build graph ───────────────────────────────────────────────────────────
    def build_graph(self, project_id: str, emails: list,
                    status_callback=None):
        """
        For each email:
          1. Run entity extraction → Neo4j
          2. Chunk body (thread-aware) → LanceDB

        Checks self.is_cancelled(project_id) between emails to allow early
        abort when the project has been deleted mid-run.
        """
        def cb(s):
            if status_callback:
                status_callback(s)

        # Fresh run — clear any stale cancel flag from a prior (deleted) run
        # that happened to reuse this project_id.
        self._clear_cancel(project_id)

        gen_model = getattr(self.llm_gen, "model", "?")
        print(f"\n  [KG Generation] Model: {gen_model} | Emails: {len(emails)}")

        extracted = []
        total = len(emails)
        for i, email in enumerate(emails):
            if self.is_cancelled(project_id):
                print(f"  [Cancel] Aborting extraction at {i}/{total} — project deleted")
                cb("cancelled")
                return

            # Detailed progress: "extracting 3/25" lets the UI show a bar
            cb(f"extracting {i+1}/{total}")

            subj = (email.get("subject", "") or "")[:55]
            print(f"  [{i+1}/{total}] Extracting: {subj}")
            t0       = time.time()
            entities = self._extract(email)
            elapsed  = time.time() - t0
            print(f"             Done in {elapsed:.1f}s — "
                  f"type: {entities.get('email_type','?')}")
            extracted.append((email, entities))

        if self.is_cancelled(project_id):
            cb("cancelled"); return

        cb("building")
        with self.driver.session() as s:
            s.run("MERGE (p:Project {id:$id}) SET p.id=$id", id=project_id)

        with self.driver.session() as s:
            for email, entities in extracted:
                if self.is_cancelled(project_id):
                    cb("cancelled"); return
                self._write(s, project_id, email, entities)

        # Vector layer — chunk + embed every email body
        cb("embedding")
        print(f"  [KG] Embedding email chunks...")
        all_email_chunks = []
        for email, _ in extracted:
            if self.is_cancelled(project_id):
                cb("cancelled"); return
            # Delete any previous chunks for this email (idempotent re-ingest)
            try:
                self.vstore.delete_email(project_id, email["id"])
            except Exception:
                pass
            chunks = chunk_email(email, target_tokens=500)
            all_email_chunks.extend(chunks)

        # Batch upsert per 100 chunks to keep memory sane
        BATCH = 100
        for i in range(0, len(all_email_chunks), BATCH):
            if self.is_cancelled(project_id):
                cb("cancelled"); return
            self.vstore.upsert_email_chunks(
                project_id, all_email_chunks[i:i+BATCH]
            )

        cb("summarising")
        print(f"  [KG] build_graph finished — {len(all_email_chunks)} email chunks embedded")

    # ── Build attachment graph ───────────────────────────────────────────────
    def build_attachment_graph(self, project_id: str, attachments: list,
                                status_callback=None) -> dict:
        """
        Process each attachment:
          1. Extract text (or VLM analysis for images)
          2. Run LLM entity extraction → Neo4j
          3. Chunk extracted text → LanceDB
        Returns {attachment_id: extracted_text} for SQLite write-back.
        """
        def cb(s):
            if status_callback: status_callback(s)

        if not attachments:
            return {}

        cb("extracting_attachments")
        print(f"  [Attachments] Processing {len(attachments)} attachment(s)...")

        extracted_texts: dict[str, str] = {}
        vector_chunks:   list[dict]     = []

        # Proper SHA-256 dedup on raw bytes, keyed per (email_id, filename, hash)
        # Content-hash → (extracted_text, insights_dict)
        # Keyed by SHA-256 of raw bytes. Thread-shared signature images
        # analyze once, reuse 7x.
        _seen: dict[str, tuple] = {}

        total_atts = len(attachments)
        for att_i, att in enumerate(attachments):
            if self.is_cancelled(project_id):
                print(f"  [Cancel] Aborting attachment processing at {att_i}/{total_atts}")
                cb("cancelled")
                return extracted_texts

            cb(f"extracting_attachments {att_i+1}/{total_atts}")

            filename = att.get("filename", "")
            data_b64 = att.get("data_b64", "")
            att_id   = att.get("id", str(uuid.uuid4()))
            email_id = att.get("email_id", "")
            subject  = att.get("subject", "")
            # Sender/date come from the parent email — caller should inject
            sender_name  = att.get("sender_name", "")
            sender_email = att.get("sender_email", "")
            date_time    = att.get("date_time", "")

            is_image = AttachmentExtractor.is_image(filename)
            if not AttachmentExtractor.supported(filename) and not is_image:
                print(f"  [ATT] Skipping unsupported: {filename}")
                continue

            # SHA-256 on raw bytes — correct content-based dedup.
            # Key by content_sha ALONE, not (email_id, filename, sha).
            # Reason: email threads carry forward signature logos, banner
            # images, etc. in every reply — bytes are identical. Per-email
            # keying forces VLM to re-analyze the same logo 7 times.
            # Content-hash keying reuses the first VLM pass across all
            # replies. Each email still gets its own attachment record
            # and vector chunks (fan-out is correct); only the expensive
            # extract+analyze step is cached.
            try:
                raw_bytes   = base64.b64decode(data_b64) if data_b64 else b""
                content_sha = hashlib.sha256(raw_bytes).hexdigest() if raw_bytes else ""
            except Exception:
                content_sha = ""
            dedup_key = content_sha  # ← was (email_id, filename, content_sha)

            if dedup_key and dedup_key in _seen:
                cached_text, cached_insights = _seen[dedup_key]
                print(f"  [ATT] Content dedup: reusing analysis for {filename} "
                      f"(sha {content_sha[:8]}...)")
                with self.driver.session() as s:
                    self._write_attachment_content(
                        s, project_id, email_id, att_id, filename,
                        cached_text, cached_insights
                    )
                extracted_texts[att_id] = cached_text
                # Still add vector chunks for this attachment — same content
                # but different parent email → different retrieval context.
                vector_chunks.extend(chunk_attachment(
                    {**att, "subject": subject,
                     "sender_name": sender_name, "sender_email": sender_email,
                     "date_time": date_time,
                     "modality": "image" if is_image else "doc"},
                    cached_text, target_tokens=500
                ))
                continue

            # Step 1: Extract text
            if is_image:
                text, method = "__IMAGE__", "image"
            else:
                text, method = AttachmentExtractor.extract(filename, data_b64)

            insights_raw = ""

            if text == "__IMAGE__":
                print(f"  [ATT] Analyzing image: {filename}")
                insights_raw = self._analyze_image_llm(filename, data_b64, subject)
                if not insights_raw:
                    print(f"  [ATT] Could not analyze image: {filename}")
                    continue
                img_insights = self._parse_json(insights_raw)
                if img_insights:
                    _summary  = img_insights.get("summary", "")
                    _points   = img_insights.get("key_points", [])
                    _doc_type = img_insights.get("document_type", "image")
                    text = f"[Image: {filename}] Type: {_doc_type}\n"
                    if _summary: text += f"Description: {_summary}\n"
                    if _points:
                        text += "Key points:\n" + "\n".join(f"- {p}" for p in _points)
                else:
                    text = f"[Image analyzed: {filename}]"
            elif not text or len(text.strip()) < 10:
                print(f"  [ATT] Could not extract text from {filename} ({method})")
                continue
            else:
                print(f"  [ATT] Extracted {len(text)} chars from {filename} ({method})")

            # Step 2: LLM analysis for structured entities
            if text != "__IMAGE__":
                att_tmpl = (ATTACHMENT_PROMPT_OLLAMA
                            if isinstance(self.llm_gen, OllamaProvider)
                            else ATTACHMENT_PROMPT_PLAIN)
                # Still cap input for extraction — the vector layer
                # gets the full chunked text. 12k is plenty for entity spotting.
                prompt = att_tmpl.format(
                    filename      = filename,
                    email_subject = subject or "Unknown email",
                    text          = text[:12000],
                )
                insights_raw = ""
                if isinstance(self.llm_gen, GeminiProvider) and filename.lower().endswith(".pdf"):
                    insights_raw = self._analyze_pdf_gemini(filename, data_b64, subject)
                if not insights_raw:
                    insights_raw, _ = self.llm_gen.generate(prompt, timeout=360)

            insights = self._parse_json(insights_raw)
            if not insights:
                print(f"  [ATT] Could not parse insights for {filename}")
                insights = {"summary": text[:200], "document_type": "unknown"}

            # Step 3: Write Neo4j
            with self.driver.session() as s:
                self._write_attachment_content(
                    s, project_id, email_id, att_id, filename, text, insights
                )

            # Step 4: Collect vector chunks
            vector_chunks.extend(chunk_attachment(
                {
                    "id":            att_id,
                    "email_id":      email_id,
                    "filename":      filename,
                    "subject":       subject,
                    "sender_name":   sender_name,
                    "sender_email":  sender_email,
                    "date_time":     date_time,
                    "modality":      "image" if is_image else "doc",
                },
                text, target_tokens=500
            ))

            _seen[dedup_key] = (text, insights)
            extracted_texts[att_id] = text

            # Rate-limit only for Gemini
            if isinstance(self.llm_gen, GeminiProvider):
                time.sleep(0.5)

        # Upsert all chunks in batches
        print(f"  [ATT] Embedding {len(vector_chunks)} attachment chunks...")
        BATCH = 100
        for i in range(0, len(vector_chunks), BATCH):
            self.vstore.upsert_attachment_chunks(
                project_id, vector_chunks[i:i+BATCH]
            )

        cb("summarising")
        print(f"  [ATT] build_attachment_graph finished — "
              f"returning {len(extracted_texts)} extracted texts")
        return extracted_texts

    # ── Project documents pipeline (Phase 2.5 of generate) ───────────────────
    def build_project_docs_graph(self, project_id: str,
                                 project_docs: list,
                                 status_callback=None) -> dict:
        """
        Process project-level reference documents (specs, work orders,
        format guides). These are NOT email attachments — they apply to
        the project as a whole, regardless of any email thread.

        For each document:
          1. Extract text via the same AttachmentExtractor used for
             email attachments (PDF/DOCX/XLSX/PPTX/TXT/CSV).
          2. Write a Neo4j ProjectDocument node (no email parent).
          3. Chunk + embed into LanceDB with a synthetic filename
             pattern `project_doc_<sha8>_<filename>` so the citation
             resolver can detect them as their own source kind.
          4. Return {doc_id: extracted_text} for SQLite write-back.

        Documents are processed serially. Failures on one doc don't
        abort the rest — extraction failures get logged and the doc
        is marked done with empty extracted_text so the pending queue
        clears.
        """
        from chunker import chunk_text

        def cb(s):
            if status_callback: status_callback(s)

        if not project_docs:
            return {}

        cb("extracting_project_docs")
        print(f"  [PDoc] Processing {len(project_docs)} project document(s)...")

        extracted_texts: dict[str, str] = {}
        vector_chunks:   list[dict]    = []

        total = len(project_docs)
        for di, d in enumerate(project_docs):
            if self.is_cancelled(project_id):
                print(f"  [Cancel] Aborting project docs at {di}/{total}")
                cb("cancelled")
                return extracted_texts

            cb(f"extracting_project_docs {di+1}/{total}")

            doc_id   = d.get("id", "")
            filename = d.get("filename", "")
            data_b64 = d.get("data_b64", "")
            sha      = d.get("content_sha256", "")
            file_size = d.get("file_size", 0)

            if not doc_id or not filename:
                continue

            print(f"  [PDoc {di+1}/{total}] Extracting: {filename}")

            # Attempt text extraction. AttachmentExtractor handles
            # PDF/DOCX/XLSX/PPTX/TXT/CSV via its existing branches.
            # If the file type is unsupported (or extraction fails),
            # we record an empty string and move on so the project
            # doesn't get stuck with a half-processed pending doc.
            text = ""
            try:
                if AttachmentExtractor.supported(filename):
                    extracted, _method = AttachmentExtractor.extract(
                        filename, data_b64, max_chars=40000,
                    )
                    if extracted == "__IMAGE__":
                        # Project doc that's an image (rare — usually
                        # specs are PDFs). Send it to the vision model
                        # the same way attachment images go.
                        try:
                            extracted = self._analyze_image_llm(
                                filename, data_b64,
                                email_subject="(project document)",
                            ) or ""
                        except Exception as e:
                            print(f"  [PDoc] Vision analysis failed: {e}")
                            extracted = ""
                    text = extracted or ""
                else:
                    print(f"  [PDoc] Unsupported file type: {filename}")
            except Exception as e:
                print(f"  [PDoc] Extraction failed for {filename}: {e}")
                text = ""

            extracted_texts[doc_id] = text

            # Write Neo4j node — even if text extraction failed, we
            # want the document represented in the graph so users can
            # at least see "this doc exists" in citations.
            try:
                with self.driver.session() as s:
                    self._write_project_doc(
                        s, project_id, doc_id, filename,
                        sha, file_size, text,
                    )
            except Exception as e:
                print(f"  [PDoc] Neo4j write failed: {e}")

            # Build embedding chunks from extracted text. We use
            # chunk_text directly (not chunk_attachment) because project
            # docs don't have an email_id parent. Synthetic filename
            # `project_doc_<sha8>_<original>.ext` is the discriminator
            # the citation router checks.
            #
            # SPECIAL CASE: XLS/XLSX files that are distress protocols
            # get smart chunking that groups each distress type with
            # its severity definitions into one coherent chunk. This
            # produces dramatically better retrieval for image-based
            # distress identification queries.
            ext_lower = ("." + filename.rsplit(".", 1)[-1].lower()) if "." in filename else ""
            used_smart_chunker = False

            if ext_lower in (".xls", ".xlsx"):
                try:
                    from xls_chunker import chunk_distress_xls
                    # Write the raw bytes to a temp file for xlrd
                    import tempfile
                    raw_bytes = base64.b64decode(data_b64) if data_b64 else b""
                    if raw_bytes:
                        with tempfile.NamedTemporaryFile(suffix=ext_lower,
                                                        delete=False) as tmp:
                            tmp.write(raw_bytes)
                            tmp_path = tmp.name
                        try:
                            smart_chunks = chunk_distress_xls(
                                tmp_path, doc_id=doc_id, filename=filename
                            )
                            if smart_chunks:
                                sha8 = (sha[:8] if sha else "00000000")
                                syn_filename = f"project_doc_{sha8}_{filename}"
                                for sc in smart_chunks:
                                    vector_chunks.append({
                                        "email_id":      "",
                                        "attachment_id": doc_id,
                                        "filename":      syn_filename,
                                        "chunk_index":   sc["chunk_index"],
                                        "chunk_text":    sc["chunk_text"],
                                        "subject":       f"Project Doc: {filename}",
                                        "sender_name":   "",
                                        "sender_email":  "",
                                        "date_time":     "",
                                        "modality":      "project_doc",
                                    })
                                used_smart_chunker = True
                                print(f"  [PDoc] Smart XLS chunker: "
                                      f"{len(smart_chunks)} distress chunks")
                        finally:
                            import os
                            os.unlink(tmp_path)
                except ImportError:
                    print(f"  [PDoc] xls_chunker not available, using standard chunking")
                except Exception as e:
                    print(f"  [PDoc] Smart XLS chunking failed, falling back: {e}")

            if not used_smart_chunker and text:
                pieces = chunk_text(text, target_tokens=500)
                if pieces:
                    sha8 = (sha[:8] if sha else "00000000")
                    syn_filename = f"project_doc_{sha8}_{filename}"
                    # Prepend filename header to the first chunk for
                    # retrieval (matches what chunk_attachment does for
                    # email attachments).
                    pieces[0] = f"Project Document: {filename}\n\n{pieces[0]}"
                    for ci, piece in enumerate(pieces):
                        vector_chunks.append({
                            "email_id":      "",        # no parent email
                            "attachment_id": doc_id,    # holds doc UUID
                            "filename":      syn_filename,
                            "chunk_index":   ci,
                            "chunk_text":    piece,
                            "subject":       f"Project Doc: {filename}",
                            "sender_name":   "",
                            "sender_email":  "",
                            "date_time":     "",
                            "modality":      "project_doc",
                        })

        # Embed all chunks in batches
        if vector_chunks:
            print(f"  [PDoc] Embedding {len(vector_chunks)} chunk(s)...")
            BATCH = 100
            for i in range(0, len(vector_chunks), BATCH):
                self.vstore.upsert_attachment_chunks(
                    project_id, vector_chunks[i:i+BATCH]
                )
            print(f"  [VectorStore] Upserted {len(vector_chunks)} project-doc chunks")

        cb("summarising")
        print(f"  [PDoc] build_project_docs_graph finished — "
              f"{len(extracted_texts)} document(s) processed")
        return extracted_texts

    def _write_project_doc(self, session, project_id: str, doc_id: str,
                           filename: str, sha: str, file_size: int,
                           extracted_text: str) -> None:
        """
        Write a ProjectDocument node to Neo4j, attached to the project
        but NOT to any email. Stores a text preview (first 1500 chars)
        for citation card display; full text lives in SQLite +
        embedded chunks in LanceDB.
        """
        text_preview = (extracted_text or "")[:1500]
        char_count   = len(extracted_text or "")
        session.run("""
            MERGE (d:ProjectDocument {id:$id})
            SET d.project_id  = $pid,
                d.filename    = $fn,
                d.sha256      = $sha,
                d.file_size   = $size,
                d.text_preview = $preview,
                d.char_count  = $chars
            WITH d
            MATCH (p:Project {id:$pid})
            MERGE (p)-[:HAS_PROJECT_DOC]->(d)
        """, id=doc_id, pid=project_id, fn=filename,
             sha=sha, size=file_size,
             preview=text_preview, chars=char_count)

    # ── Project doc image pipeline (Phase 2.6 of generate) ──────────────────
    def build_project_doc_images_graph(self, project_id: str,
                                       project_doc_images: list,
                                       status_callback=None) -> dict:
        """
        Process inline images extracted from project doc PDFs.

        Mirrors build_image_graph (which processes email images) but with
        these differences:
          - Parent is a ProjectDocument (not an Email) in Neo4j
          - Filename pattern: `project_doc_image_p<N>_<sha8>.png`
            (vs `image_p<N>_<sha8>.png` for email images)
          - Modality: "project_doc_image"

        Same per-image flow:
          1. Send to qwen2.5vl with caption + surrounding context.
          2. Get description, embed into LanceDB for retrieval.
          3. Write ProjectDocImage node linked to ProjectDocument.
          4. Return {image_id: description} for SQLite write-back.

        Same SHA-cache dedup so identical images across project docs
        (a logo on multiple specs, the same diagram referenced twice)
        only invoke the VLM once.
        """
        def cb(s):
            if status_callback: status_callback(s)

        if not project_doc_images:
            return {}

        cb("extracting_project_doc_images")
        print(f"  [PDocIMG] Processing {len(project_doc_images)} project-doc image(s)...")

        descriptions: dict[str, str] = {}
        vector_chunks: list[dict]    = []
        sha_cache:    dict[str, str] = {}

        total = len(project_doc_images)
        for img_i, img in enumerate(project_doc_images):
            if self.is_cancelled(project_id):
                print(f"  [Cancel] Aborting project-doc images at {img_i}/{total}")
                cb("cancelled")
                return descriptions

            cb(f"extracting_project_doc_images {img_i+1}/{total}")

            img_id        = img.get("id", "")
            doc_id        = img.get("project_doc_id", "")
            doc_filename  = img.get("doc_filename", "(unknown spec)")
            sha           = img.get("sha256", "")
            png_b64       = img.get("png_b64", "")
            caption       = img.get("caption", "") or ""
            context       = img.get("context", "") or ""
            page_num      = img.get("page_num", 0) or 0

            if not png_b64 or not img_id:
                continue

            # Dedup by sha within this batch
            description = sha_cache.get(sha, "")
            if not description:
                print(f"  [PDocIMG {img_i+1}/{total}] Analyzing "
                      f"(p{page_num}, {img.get('width')}x{img.get('height')}): "
                      f"{caption[:60]!r}")
                # Reuse the same VLM call as email images. The "subject"
                # arg is used as a parent-context anchor in the prompt;
                # for project docs we pass the doc's filename so the
                # description picks up "this is from <Spec X>". Note:
                # the parameter is positional (named email_subject in
                # the function) — passing as kwarg=subject fails.
                description = self._analyze_inline_image(
                    png_b64, caption, context,
                    f"Project document: {doc_filename}",
                )
                if description:
                    sha_cache[sha] = description
                else:
                    fallback = f"Image from project document {doc_filename}"
                    if caption:
                        fallback += f"\nCaption: {caption}"
                    if context:
                        fallback += f"\nContext: {context[:300]}"
                    description = fallback
                    print(f"  [PDocIMG] VLM returned empty; using caption fallback")

            descriptions[img_id] = description

            # Write to Neo4j: a ProjectDocImage node linked to its doc
            try:
                with self.driver.session() as s:
                    self._write_project_doc_image(
                        s, project_id, doc_id, img_id,
                        sha, page_num, caption, description,
                    )
            except Exception as e:
                print(f"  [PDocIMG] Neo4j write failed: {e}")

            # Build a chunk for retrieval. Synthetic filename uses
            # `project_doc_image_p<N>_<sha8>.png` so the citation router
            # can distinguish project-doc images from email images.
            chunk_text = self._build_project_doc_image_chunk_text(
                caption, description, doc_filename, page_num,
            )
            vector_chunks.append({
                "email_id":      "",           # no parent email
                "image_id":      img_id,
                "image_sha":     sha,
                "filename":      f"project_doc_image_p{page_num}_{sha[:8]}.png",
                "chunk_index":   0,
                "chunk_text":    chunk_text,
                "subject":       f"Project Doc: {doc_filename}",
                "sender_name":   "",
                "sender_email":  "",
                "date_time":     "",
                "modality":      "project_doc_image",
                "page_num":      page_num,
            })

        # Embed via the same upsert_attachment_chunks path; the
        # filename pattern is the discriminator at retrieval time.
        if vector_chunks:
            # Unload VLM from GPU before embedding
            try:
                import requests as _req
                _req.post(f"{self.vlm.url}/api/generate",
                          json={"model": self.vlm.model, "keep_alive": 0},
                          timeout=10)
                print(f"  [PDocIMG] Unloaded VLM from GPU to free VRAM")
                import time; time.sleep(3)
            except Exception:
                pass

            print(f"  [PDocIMG] Embedding {len(vector_chunks)} chunk(s)...")
            BATCH = 32
            for i in range(0, len(vector_chunks), BATCH):
                shaped = [
                    {**c, "attachment_id": c["image_id"]}
                    for c in vector_chunks[i:i+BATCH]
                ]
                self.vstore.upsert_attachment_chunks(project_id, shaped)
            print(f"  [VectorStore] Upserted {len(vector_chunks)} project-doc-image chunks")

        cb("summarising")
        print(f"  [PDocIMG] build_project_doc_images_graph finished — "
              f"{len(descriptions)} image(s) described")
        return descriptions

    def _write_project_doc_image(self, session, project_id: str,
                                 doc_id: str, img_id: str,
                                 sha: str, page_num: int,
                                 caption: str, description: str) -> None:
        """
        Write a ProjectDocImage node to Neo4j, linked to its parent
        ProjectDocument. Mirrors _write_inline_image but with a
        ProjectDocument parent instead of an Email parent.
        """
        session.run("""
            MERGE (i:ProjectDocImage {id:$id})
            SET i.project_id     = $pid,
                i.project_doc_id = $did,
                i.sha256         = $sha,
                i.page_num       = $page,
                i.caption        = $caption,
                i.description    = $description
            WITH i
            MATCH (d:ProjectDocument {id:$did, project_id:$pid})
            MERGE (d)-[:HAS_PROJECT_DOC_IMAGE]->(i)
        """, id=img_id, pid=project_id, did=doc_id,
             sha=sha, page=page_num, caption=caption,
             description=description)

    def _build_project_doc_image_chunk_text(self, caption: str,
                                            description: str,
                                            doc_filename: str,
                                            page_num: int) -> str:
        """
        Format the chunk text for a project-doc image. Includes the
        document filename + page number so retrieval surfaces the
        right doc context, plus the caption + VLM description.
        Same shape as _build_image_chunk_text but with doc context
        instead of email context.

        IMPORTANT: The keyword block at the end is critical for
        retrieval consistency. Without it, the VLM description is the
        ONLY semantic signal in the embedding, and if the VLM describes
        "a road with an embankment" without using the words
        "environmental layer" or "marking", vector similarity drops
        and the chunk misses retrieval for queries using those terms.
        The keywords ensure the embedding space covers the vocabulary
        users actually search with.
        """
        parts = []
        parts.append(f"[IMAGE - ENGINEERING DIAGRAM / SPECIFICATION FIGURE]")
        parts.append(f"Source document: {doc_filename}")
        if page_num:
            parts.append(f"Page: {page_num}")
        if caption:
            parts.append(f"Caption: {caption}")
        if description:
            parts.append(f"Visual content: {description}")
        # Domain keyword block — dramatically improves retrieval
        # consistency by ensuring the embedding captures vocabulary
        # users actually search with, even when the VLM description
        # doesn't use these exact terms.
        parts.append(
            "Keywords: environment layer, environmental marking, ditch, "
            "embankment, median, road boundary, outer edge of earthworks, "
            "interchange, tunnel, bridge, urban, service road, curb, "
            "carriageway, slope, diagram, figure, specification, marking, "
            "cross section, road profile, boundary definition, earthworks edge"
        )
        return "\n".join(parts)

    # ── Image analysis pipeline (Phase 3 of generate) ────────────────────────
    def build_image_graph(self, project_id: str, images: list,
                          status_callback=None) -> dict:
        """
        Process inline images extracted from PDF email bodies.

        For each image:
          1. Send to vision model with caption + surrounding context.
          2. Get a free-text description tuned for retrieval.
          3. Embed the description as a chunk in LanceDB so questions
             like "show me the bus stop diagram" can find the image.
          4. Write a Neo4j InlineImage node linked to the parent email.
          5. Return {image_id: description} for SQLite write-back.

        Images are deduped by sha256 across the batch — if the same image
        appears in multiple emails (e.g. a logo or diagram referenced in
        a thread), the VLM only runs once and the description is reused.
        """
        def cb(s):
            if status_callback: status_callback(s)

        if not images:
            return {}

        cb("extracting_images")
        print(f"  [Images] Processing {len(images)} inline image(s)...")

        descriptions: dict[str, str] = {}  # image_id -> description
        vector_chunks: list[dict]    = []
        # Cache by sha so identical images across emails analyze once
        sha_cache: dict[str, str]    = {}

        total = len(images)
        for img_i, img in enumerate(images):
            if self.is_cancelled(project_id):
                print(f"  [Cancel] Aborting image processing at {img_i}/{total}")
                cb("cancelled")
                return descriptions

            cb(f"extracting_images {img_i+1}/{total}")

            img_id    = img.get("id", "")
            email_id  = img.get("email_id", "")
            sha       = img.get("sha256", "")
            png_b64   = img.get("png_b64", "")
            caption   = img.get("caption", "")
            context   = img.get("context", "")
            page_num  = img.get("page_num", 0)
            subject   = img.get("subject", "")
            sender_name  = img.get("sender_name", "")
            sender_email = img.get("sender_email", "")
            date_time    = img.get("date_time", "")

            if not png_b64 or not img_id:
                continue

            # Dedup against shas analyzed earlier in this batch
            description = sha_cache.get(sha, "")
            if not description:
                print(f"  [IMG {img_i+1}/{total}] Analyzing "
                      f"(p{page_num}, {img.get('width')}x{img.get('height')}): "
                      f"{caption[:60]!r}")
                description = self._analyze_inline_image(
                    png_b64, caption, context, subject
                )
                if description:
                    sha_cache[sha] = description
                else:
                    # Fall back to the caption + context so the image is
                    # still retrievable, just without rich VLM details.
                    fallback = f"Image with caption: {caption}"
                    if context:
                        fallback += f"\nContext: {context[:300]}"
                    description = fallback
                    print(f"  [IMG] VLM returned empty; using caption fallback")

            descriptions[img_id] = description

            # Write to Neo4j: an InlineImage node linked to its email
            try:
                with self.driver.session() as s:
                    self._write_inline_image(
                        s, project_id, email_id, img_id,
                        sha, page_num, caption, description
                    )
            except Exception as e:
                print(f"  [IMG] Neo4j write failed: {e}")

            # Build a vector chunk from the description so the image
            # is searchable by content. We use a synthetic chunk format
            # similar to attachment chunks but with an image_id field.
            chunk_text = self._build_image_chunk_text(
                caption, description, subject, page_num
            )
            vector_chunks.append({
                "email_id":      email_id,
                "image_id":      img_id,
                "image_sha":     sha,
                "filename":      f"image_p{page_num}_{sha[:8]}.png",
                "chunk_index":   0,
                "chunk_text":    chunk_text,
                "subject":       subject,
                "sender_name":   sender_name,
                "sender_email":  sender_email,
                "date_time":     date_time,
                "modality":      "image",
                "page_num":      page_num,
            })

        # Embed all image-description chunks. We piggyback on the
        # attachment chunk store — same shape (email_id, attachment_id,
        # filename), with attachment_id holding the image_id and the
        # filename pseudo-formatted to mark it as an image. This keeps
        # the retrieval path uniform: search returns chunks regardless
        # of whether they came from email body, attachment, or image.
        if vector_chunks:
            # ── Unload VLM from GPU before embedding ──────────────
            # The VLM (qwen2.5vl:7b) holds ~5GB VRAM after image analysis.
            # If we don't unload it, the embedder can't load → CUDA OOM.
            try:
                import requests as _req
                _req.post(f"{self.vlm.url}/api/generate",
                          json={"model": self.vlm.model, "keep_alive": 0},
                          timeout=10)
                print(f"  [IMG] Unloaded VLM ({self.vlm.model}) from GPU to free VRAM")
                import time; time.sleep(3)  # give GPU time to release memory
            except Exception as unload_err:
                print(f"  [IMG] VLM unload warning: {unload_err}")

            print(f"  [IMG] Embedding {len(vector_chunks)} image description chunk(s)...")
            BATCH = 32
            for i in range(0, len(vector_chunks), BATCH):
                # We deliberately reuse upsert_attachment_chunks — the
                # vector store schema already has email_id + attachment_id
                # + filename columns, and we map image_id → attachment_id
                # so retrieval doesn't need to know the difference.
                # Citation resolution checks the filename pattern
                # (image_p{page}_{sha}.png) to surface as image-kind.
                shaped = [
                    {**c, "attachment_id": c["image_id"]}
                    for c in vector_chunks[i:i+BATCH]
                ]
                self.vstore.upsert_attachment_chunks(project_id, shaped)
            print(f"  [VectorStore] Upserted {len(vector_chunks)} image chunks")

        cb("summarising")
        print(f"  [IMG] build_image_graph finished — "
              f"{len(descriptions)} image(s) described")
        return descriptions

    def _build_image_chunk_text(self, caption: str, description: str,
                                 email_subject: str, page_num: int) -> str:
        """
        Compose a richly tagged chunk text for image-description retrieval.

        The keyword block ensures the embedding captures domain vocabulary
        that users search with, even when the VLM description doesn't use
        those exact terms. Same rationale as _build_project_doc_image_chunk_text.
        """
        parts = [f"[IMAGE from email: {email_subject}]"]
        if page_num:
            parts.append(f"Page: {page_num}")
        if caption:
            parts.append(f"Caption: {caption}")
        if description:
            parts.append(f"Visual content: {description}")
        parts.append(
            "Keywords: road engineering, specification, diagram, figure, "
            "boundary, marking, layer, ditch, embankment, median, "
            "interchange, earthworks, environment, road survey, "
            "cross section, road profile, technical drawing"
        )
        return "\n".join(parts)

    def _analyze_inline_image(self, png_b64: str, caption: str,
                              context: str, email_subject: str) -> str:
        """
        Send a single image to the vision model with caption + context
        as anchoring information. Returns a 2-4 sentence description or
        an empty string on failure.

        Uses the same Ollama VLM stack that handles attachment images,
        but with the INLINE_IMAGE_PROMPT and free-text output.
        """
        prompt = INLINE_IMAGE_PROMPT.format(
            email_subject=(email_subject or "unknown")[:200],
            caption=(caption or "(no caption)")[:300],
            context=(context or "(no surrounding text)")[:1500],
        )

        # Gemini path (if configured)
        if isinstance(self.llm_vis, GeminiProvider) and self.llm_vis._client:
            try:
                from google.genai import types as gtypes
                img_bytes = base64.b64decode(png_b64)
                response = self.llm_vis._client.models.generate_content(
                    model    = self.llm_vis.model,
                    contents = [
                        gtypes.Part.from_bytes(data=img_bytes, mime_type="image/png"),
                        prompt,
                    ],
                    config = gtypes.GenerateContentConfig(
                        temperature=0.1, max_output_tokens=512,
                    ),
                )
                return (response.text or "").strip()
            except Exception as e:
                print(f"  [Vision/Gemini] inline image: {e}")
                return ""

        # Ollama path (default for local deployment)
        if isinstance(self.llm_vis, OllamaProvider):
            try:
                r = requests.post(
                    f"{self.llm_vis.url}/api/chat",
                    json={
                        "model":    self.llm_vis.model,
                        "messages": [{
                            "role":    "user",
                            "content": prompt,
                            "images":  [png_b64],
                        }],
                        "stream":     False,
                        "keep_alive": "30m",
                        "options": {
                            "temperature": 0.3,
                            "num_predict": 1500,  # 2-4 sentences is plenty
                        },
                    },
                    timeout=180,
                )

                if r.ok:
                    result = r.json().get("message", {}).get("content", "")
                    if result:
                        # Strip <think> reasoning blocks if the model emits them
                        result = re.sub(r"<think>.*?</think>", "", result,
                                        flags=re.DOTALL | re.IGNORECASE).strip()
                        return result
                else:
                    print(f"  [Vision/Ollama] inline image HTTP {r.status_code}")
            except requests.Timeout:
                print(f"  [Vision/Ollama] inline image timeout after 180s")
            except Exception as e:
                print(f"  [Vision/Ollama] inline image: {e}")
        return ""

    def _write_inline_image(self, session, project_id: str, email_id: str,
                            img_id: str, sha: str, page_num: int,
                            caption: str, description: str) -> None:
        """Write an InlineImage node to Neo4j linked to its parent email."""
        session.run("""
            MERGE (i:InlineImage {id:$id})
            SET i.project_id  = $pid,
                i.email_id    = $eid,
                i.sha256      = $sha,
                i.page_num    = $page,
                i.caption     = $cap,
                i.description = $desc
            WITH i
            MATCH (e:Email {id:$eid})
            MERGE (e)-[:HAS_INLINE_IMAGE]->(i)
        """, id=img_id, pid=project_id, eid=email_id,
             sha=sha, page=page_num,
             cap=(caption or "")[:300],
             desc=(description or "")[:2000])

    # ── Image analysis (unchanged logic) ─────────────────────────────────────
    def _analyze_image_llm(self, filename: str, data_b64: str,
                           email_subject: str) -> str:
        if isinstance(self.llm_vis, GeminiProvider) and self.llm_vis._client:
            try:
                from google.genai import types as gtypes
                ext = filename.rsplit(".", 1)[-1].lower()
                mime_map = {"png": "image/png", "jpg": "image/jpeg",
                            "jpeg": "image/jpeg", "gif": "image/gif",
                            "webp": "image/webp", "bmp": "image/bmp"}
                mime = mime_map.get(ext, "image/png")
                img_bytes = base64.b64decode(data_b64)
                response  = self.llm_vis._client.models.generate_content(
                    model    = self.llm_vis.model,
                    contents = [
                        gtypes.Part.from_bytes(data=img_bytes, mime_type=mime),
                        IMAGE_PROMPT.format(email_subject=email_subject or "unknown"),
                    ],
                    config = gtypes.GenerateContentConfig(
                        temperature=0.1, max_output_tokens=1024
                    ),
                )
                return response.text or ""
            except Exception as e:
                print(f"  [Vision/Gemini] {e}")
                return ""

        if isinstance(self.llm_vis, OllamaProvider):
            try:
                r = requests.post(
                    f"{self.llm_vis.url}/api/chat",
                    json={
                        "model":    self.llm_vis.model,
                        "messages": [{
                            "role": "user",
                            "content": IMAGE_PROMPT.format(
                                email_subject=email_subject or "unknown"
                            ),
                            "images": [data_b64],
                        }],
                        "stream":  False,
                        "keep_alive": "30m",
                        "options": {"temperature": 0.3, "num_predict": 1500},
                    },
                    timeout=180,
                )
                if r.ok:
                    result = r.json().get("message", {}).get("content", "")
                    if result and len(result) > 20:
                        result = re.sub(r"<think>.*?</think>", "", result,
                                        flags=re.DOTALL | re.IGNORECASE).strip()
                        return result
                    print(f"  [Vision/Ollama] Empty response from {self.llm_vis.model}")
                else:
                    print(f"  [Vision/Ollama] HTTP {r.status_code}")
            except Exception as e:
                print(f"  [Vision/Ollama] {e}")
        return ""

    def _analyze_pdf_gemini(self, filename: str, data_b64: str,
                            email_subject: str) -> str:
        if not isinstance(self.llm_gen, GeminiProvider) or not self.llm_gen._client:
            return ""
        try:
            from google.genai import types as gtypes
            pdf_bytes = base64.b64decode(data_b64)
            response  = self.llm_gen._client.models.generate_content(
                model    = self.llm_gen.model,
                contents = [
                    gtypes.Part.from_bytes(data=pdf_bytes, mime_type="application/pdf"),
                    f"""Analyze this PDF document '{filename}' from email '{email_subject}'.
Return ONLY a JSON object with these fields:
document_type, summary, key_points (list), decisions (list of {{description, confidence}}),
requirements (list), people_mentioned (list of {{name, role}}),
action_items (list of {{task, assigned_to}}), topics (list), data_tables (list)""",
                ],
                config = gtypes.GenerateContentConfig(
                    temperature=0.1, max_output_tokens=2048
                ),
            )
            return response.text or ""
        except Exception as e:
            print(f"  [Gemini PDF] {e}")
            return ""

    # ── ID helpers ───────────────────────────────────────────────────────────
    def _make_id(self, email: str, name: str) -> str:
        key = (email or name or "unknown").lower().strip()
        return str(uuid.uuid5(uuid.NAMESPACE_URL, f"person:{key}"))

    # ── Write email + entities to Neo4j ──────────────────────────────────────
    def _write(self, session, project_id: str, email: dict, entities: dict):
        eid = email["id"]
        att_names = []
        try:
            raw_atts = json.loads(email.get("attachments") or "[]")
            att_names = [a.get("name", "") for a in raw_atts if a.get("name")]
        except Exception:
            pass
        try:
            alt_names = json.loads(email.get("attachment_names") or "[]")
            for n in alt_names:
                if n and n not in att_names:
                    att_names.append(n)
        except Exception:
            pass

        session.run("""
            MERGE (e:Email {id:$id})
            SET e.subject         = $subject,
                e.sender_name     = $sender_name,
                e.sender_email    = $sender_email,
                e.date_time       = $date_time,
                e.email_type      = $etype,
                e.sentiment       = $sentiment,
                e.key_info        = $key_info,
                e.project_id      = $pid,
                e.attachment_names = $att_names_str,
                e.attachment_count = $att_count
            WITH e
            MATCH (p:Project {id:$pid})
            MERGE (e)-[:BELONGS_TO]->(p)
        """, id=eid, subject=email.get("subject","")[:500],
             sender_name=email.get("sender_name",""),
             sender_email=email.get("sender_email",""),
             date_time=email.get("date_time",""),
             etype=entities.get("email_type","general"),
             sentiment=entities.get("sentiment","neutral"),
             key_info=(entities.get("key_info","") or "")[:500],
             pid=project_id,
             att_names_str=json.dumps(att_names),
             att_count=len(att_names))

        # Sender
        sname = email.get("sender_name","") or email.get("sender_email","")
        if sname:
            pid_ = self._make_id(email.get("sender_email",""), sname)
            session.run("""
                MERGE (p:Person {id:$id})
                SET p.name = $name, p.email = $email
                WITH p MATCH (e:Email {id:$eid})
                MERGE (e)-[:SENT_BY]->(p)
            """, id=pid_, name=sname,
                 email=email.get("sender_email",""), eid=eid)

        # People mentioned
        for person in (entities.get("people") or [])[:20]:
            nm = (person.get("name") or "").strip()
            if not nm or len(nm) < 2: continue
            p_id = self._make_id(person.get("email",""), nm)
            session.run("""
                MERGE (p:Person {id:$id})
                SET p.name = $name,
                    p.email = coalesce($email, p.email),
                    p.role = coalesce($role, p.role)
                WITH p MATCH (e:Email {id:$eid})
                MERGE (p)-[:MENTIONED_IN]->(e)
            """, id=p_id, name=nm,
                 email=person.get("email",""),
                 role=person.get("role",""), eid=eid)

        # Decisions
        for dec in (entities.get("decisions") or [])[:10]:
            desc = (dec.get("description") or "").strip()
            if not desc: continue
            dec_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{eid}:dec:{desc[:50]}"))
            session.run("""
                MERGE (d:Decision {id:$id})
                SET d.description = $desc,
                    d.made_by     = $mb,
                    d.confidence  = $conf,
                    d.project_id  = $pid
                WITH d MATCH (e:Email {id:$eid})
                MERGE (e)-[:CONTAINS_DECISION]->(d)
            """, id=dec_id, desc=desc,
                 mb=dec.get("made_by",""),
                 conf=float(dec.get("confidence", 0.8)),
                 pid=project_id, eid=eid)

        # Queries
        for q in (entities.get("queries") or [])[:10]:
            qtext = (q.get("question") or "").strip()
            if not qtext: continue
            q_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{eid}:q:{qtext[:50]}"))
            session.run("""
                MERGE (q:Query {id:$id})
                SET q.question   = $qt,
                    q.raised_by  = $rb,
                    q.status     = $st,
                    q.project_id = $pid
                WITH q MATCH (e:Email {id:$eid})
                MERGE (e)-[:RAISES_QUERY]->(q)
            """, id=q_id, qt=qtext,
                 rb=q.get("raised_by",""),
                 st=q.get("status","open"),
                 pid=project_id, eid=eid)

        # Action items
        for act in (entities.get("action_items") or [])[:10]:
            task = (act.get("task") or "").strip()
            if not task: continue
            act_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{eid}:act:{task[:50]}"))
            session.run("""
                MERGE (a:ActionItem {id:$id})
                SET a.task        = $task,
                    a.assigned_to = $at,
                    a.deadline    = $dl,
                    a.project_id  = $pid
                WITH a MATCH (e:Email {id:$eid})
                MERGE (e)-[:HAS_ACTION_ITEM]->(a)
            """, id=act_id, task=task,
                 at=act.get("assigned_to",""),
                 dl=act.get("deadline",""),
                 pid=project_id, eid=eid)

        # Attachments
        for name in att_names:
            if not name: continue
            a_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{eid}:att:{name}"))
            session.run("""
                MERGE (a:Attachment {id:$id})
                SET a.name = $name, a.project_id = $pid
                WITH a MATCH (e:Email {id:$eid})
                MERGE (e)-[:HAS_ATTACHMENT]->(a)
            """, id=a_id, name=name, pid=project_id, eid=eid)

    # ── Write attachment insights ────────────────────────────────────────────
    def _write_attachment_content(self, session, project_id: str,
                                  email_id: str, att_id: str,
                                  filename: str, text: str, insights: dict):
        doc_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{email_id}:{filename}"))

        session.run("""
            MERGE (d:DocumentContent {id:$id})
            SET d.filename      = $fn,
                d.document_type = $dtype,
                d.summary       = $summary,
                d.text_preview  = $preview,
                d.char_count    = $chars,
                d.email_id      = $eid,
                d.project_id    = $pid
        """, id=doc_id, fn=filename,
             dtype=insights.get("document_type","unknown"),
             summary=(insights.get("summary","") or "")[:500],
             preview=(text or "")[:300],
             chars=len(text or ""),
             eid=email_id, pid=project_id)

        session.run("""
            MATCH (d:DocumentContent {id:$did})
            MATCH (e:Email {id:$eid})
            MERGE (d)-[:CONTENT_OF]->(e)
        """, did=doc_id, eid=email_id)

        session.run("""
            MATCH (d:DocumentContent {id:$did})
            MATCH (a:Attachment {name:$fn})
            MERGE (d)-[:EXTRACTED_FROM]->(a)
        """, did=doc_id, fn=filename)

        for i, point in enumerate((insights.get("key_points") or [])[:10]):
            if not point: continue
            ins_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{doc_id}:point:{i}"))
            session.run("""
                MERGE (i:DocumentInsight {id:$id})
                SET i.type        = 'key_point',
                    i.description = $desc,
                    i.source_doc  = $fn,
                    i.project_id  = $pid
                WITH i MATCH (d:DocumentContent {id:$did})
                MERGE (i)-[:FROM_DOCUMENT]->(d)
            """, id=ins_id, desc=str(point)[:300],
                 fn=filename, did=doc_id, pid=project_id)

        for dec in (insights.get("decisions") or [])[:5]:
            desc = (dec.get("description") or "").strip()
            if not desc: continue
            dec_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{doc_id}:dec:{desc[:50]}"))
            session.run("""
                MERGE (d:Decision {id:$id})
                SET d.description = $desc,
                    d.source      = $fn,
                    d.confidence  = $conf,
                    d.project_id  = $pid
                WITH d MATCH (e:Email {id:$eid})
                MERGE (e)-[:CONTAINS_DECISION]->(d)
            """, id=dec_id, desc=desc, fn=filename,
                 conf=float(dec.get("confidence", 0.8)),
                 eid=email_id, pid=project_id)

        for i, req in enumerate((insights.get("requirements") or [])[:10]):
            if not req: continue
            req_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{doc_id}:req:{i}"))
            session.run("""
                MERGE (i:DocumentInsight {id:$id})
                SET i.type        = 'requirement',
                    i.description = $desc,
                    i.source_doc  = $fn,
                    i.project_id  = $pid
                WITH i MATCH (d:DocumentContent {id:$did})
                MERGE (i)-[:FROM_DOCUMENT]->(d)
            """, id=req_id, desc=str(req)[:300],
                 fn=filename, did=doc_id, pid=project_id)

        for act in (insights.get("action_items") or [])[:5]:
            task = (act.get("task") or "").strip()
            if not task: continue
            act_id = str(uuid.uuid5(uuid.NAMESPACE_URL,
                                   f"{doc_id}:act:{task[:50]}"))
            session.run("""
                MERGE (a:ActionItem {id:$id})
                SET a.task        = $task,
                    a.assigned_to = $at,
                    a.source      = $fn,
                    a.project_id  = $pid
                WITH a MATCH (e:Email {id:$eid})
                MERGE (e)-[:HAS_ACTION_ITEM]->(a)
            """, id=act_id, task=task,
                 at=act.get("assigned_to",""), fn=filename,
                 eid=email_id, pid=project_id)

        for person in (insights.get("people_mentioned") or [])[:10]:
            nm = (person.get("name") or "").strip()
            if not nm or len(nm) < 2: continue
            p_id = self._make_id("", nm)
            session.run("""
                MERGE (p:Person {id:$id})
                SET p.name = $name,
                    p.role = coalesce($role, p.role)
                WITH p MATCH (e:Email {id:$eid})
                MERGE (p)-[:MENTIONED_IN]->(e)
            """, id=p_id, name=nm,
                 role=person.get("role",""), eid=email_id)

    # ── Graph data for visualisation ─────────────────────────────────────────
    def get_graph_data(self, project_id: str) -> dict:
        nodes, edges = [], []
        with self.driver.session() as s:
            rows = s.run("""
                MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                OPTIONAL MATCH (e)-[:SENT_BY]->(p:Person)
                OPTIONAL MATCH (e)-[:CONTAINS_DECISION]->(d:Decision)
                OPTIONAL MATCH (e)-[:RAISES_QUERY]->(q:Query)
                OPTIONAL MATCH (e)-[:HAS_ACTION_ITEM]->(a:ActionItem)
                OPTIONAL MATCH (e)-[:HAS_ATTACHMENT]->(at:Attachment)
                RETURN e, p, collect(DISTINCT d) as decisions,
                       collect(DISTINCT q) as queries,
                       collect(DISTINCT a) as actions,
                       collect(DISTINCT at) as attachments
            """, pid=project_id)

            seen = set()
            for row in rows:
                e = row["e"]
                if e["id"] not in seen:
                    nodes.append({
                        "id": e["id"], "label": (e.get("subject") or "")[:40],
                        "group": "email", "title": e.get("key_info",""),
                    })
                    seen.add(e["id"])

                p = row["p"]
                if p and p["id"] not in seen:
                    nodes.append({
                        "id": p["id"], "label": p.get("name",""),
                        "group": "person",
                    })
                    seen.add(p["id"])
                    edges.append({"from": e["id"], "to": p["id"],
                                  "label": "sent_by"})

                for d in row["decisions"]:
                    if d and d["id"] not in seen:
                        nodes.append({
                            "id": d["id"],
                            "label": (d.get("description") or "")[:30],
                            "group": "decision",
                            "title": d.get("description",""),
                        })
                        seen.add(d["id"])
                        edges.append({"from": e["id"], "to": d["id"],
                                      "label": "decision"})

                for q in row["queries"]:
                    if q and q["id"] not in seen:
                        nodes.append({
                            "id": q["id"],
                            "label": (q.get("question") or "")[:30],
                            "group": "query",
                            "title": q.get("question",""),
                        })
                        seen.add(q["id"])
                        edges.append({"from": e["id"], "to": q["id"],
                                      "label": "query"})

                for a in row["actions"]:
                    if a and a["id"] not in seen:
                        nodes.append({
                            "id": a["id"],
                            "label": (a.get("task") or "")[:30],
                            "group": "action",
                            "title": a.get("task",""),
                        })
                        seen.add(a["id"])
                        edges.append({"from": e["id"], "to": a["id"],
                                      "label": "action"})

                for at in row["attachments"]:
                    if at and at["id"] not in seen:
                        nodes.append({
                            "id": at["id"],
                            "label": (at.get("name") or "")[:30],
                            "group": "attachment",
                        })
                        seen.add(at["id"])
                        edges.append({"from": e["id"], "to": at["id"],
                                      "label": "attachment"})

        # Compute summary stats from the assembled nodes. This is what the
        # frontend stat-chips need — emails, people, decisions, queries,
        # action items, attachments. Derived from the same data we're
        # already returning so the numbers always agree with the graph.
        stats = {
            "emails":      sum(1 for n in nodes if n["group"] == "email"),
            "people":      sum(1 for n in nodes if n["group"] == "person"),
            "decisions":   sum(1 for n in nodes if n["group"] == "decision"),
            "queries":     sum(1 for n in nodes if n["group"] == "query"),
            "actions":     sum(1 for n in nodes if n["group"] == "action"),
            "attachments": sum(1 for n in nodes if n["group"] == "attachment"),
        }
        return {"nodes": nodes, "edges": edges, "stats": stats}

    # ══════════════════════════════════════════════════════════════════════════
    #  CHAT — vector-first hybrid retrieval with provenance citations
    # ══════════════════════════════════════════════════════════════════════════

    def _parse_date_from_question(self, question: str) -> Optional[str]:
        """
        Extract a date from the user's question and normalize to 'YYYY-MM-DD'
        (or shorter prefix like 'YYYY-MM' or 'YYYY' if only partial).

        Handles formats:
          - 2025-10-30, 2025/10/30
          - 30/10/2025, 30-10-2025, 30.10.2025 (DD/MM/YYYY — common in India/AU)
          - 10/30/2025 (MM/DD/YYYY — ambiguous, treated same as DD/MM)
          - "October 30, 2025", "Oct 30 2025", "30 October 2025"
          - "2025-11", "November 2025", "Nov 2025"
          - "2025"

        Returns None if no date found.
        """
        import re as _re
        q = question.strip()

        MONTHS = {
            "jan": 1, "january": 1, "feb": 2, "february": 2, "mar": 3, "march": 3,
            "apr": 4, "april": 4, "may": 5, "jun": 6, "june": 6,
            "jul": 7, "july": 7, "aug": 8, "august": 8, "sep": 9, "sept": 9,
            "september": 9, "oct": 10, "october": 10, "nov": 11, "november": 11,
            "dec": 12, "december": 12,
        }
        month_pat = r"(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|"\
                    r"jun(?:e)?|jul(?:y)?|aug(?:ust)?|sept?(?:ember)?|"\
                    r"oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)"

        def _pad(d: int) -> str:
            return f"{d:02d}"

        # 1. ISO format YYYY-MM-DD or YYYY/MM/DD (with optional day)
        m = _re.search(r"\b(\d{4})[-/](\d{1,2})(?:[-/](\d{1,2}))?\b", q)
        if m:
            y = int(m.group(1)); mo = int(m.group(2))
            d = int(m.group(3)) if m.group(3) else None
            if 1 <= mo <= 12:
                if d and 1 <= d <= 31:
                    return f"{y}-{_pad(mo)}-{_pad(d)}"
                return f"{y}-{_pad(mo)}"

        # 2. DD/MM/YYYY or D-M-YYYY or D.M.YYYY (day-first, common outside US)
        m = _re.search(r"\b(\d{1,2})[-/.](\d{1,2})[-/.](\d{4})\b", q)
        if m:
            a = int(m.group(1)); b = int(m.group(2)); y = int(m.group(3))
            # Decide DD/MM vs MM/DD: if a>12, it's a day; if b>12, it's a month.
            # Otherwise default to DD/MM (international convention).
            if a > 12 and b <= 12:
                d, mo = a, b
            elif b > 12 and a <= 12:
                d, mo = b, a   # user wrote MM/DD
            else:
                d, mo = a, b   # default DD/MM
            if 1 <= mo <= 12 and 1 <= d <= 31:
                return f"{y}-{_pad(mo)}-{_pad(d)}"

        # 3. "October 30, 2025" / "Oct 30 2025" / "30 October 2025" / "30th Oct 2025"
        m = _re.search(rf"\b({month_pat})\s+(\d{{1,2}})(?:st|nd|rd|th)?,?\s+(\d{{4}})\b",
                       q, _re.IGNORECASE)
        if m:
            mo = MONTHS[m.group(1).lower()[:3] if m.group(1).lower()[:4] != "sept"
                        else "sept"]
            # simpler: look up on the full key
            key = m.group(1).lower()
            mo = MONTHS.get(key, MONTHS.get(key[:3], 0))
            d, y = int(m.group(2)), int(m.group(3))
            if mo:
                return f"{y}-{_pad(mo)}-{_pad(d)}"

        m = _re.search(rf"\b(\d{{1,2}})(?:st|nd|rd|th)?\s+({month_pat})\s+(\d{{4}})\b",
                       q, _re.IGNORECASE)
        if m:
            d = int(m.group(1))
            key = m.group(2).lower()
            mo = MONTHS.get(key, MONTHS.get(key[:3], 0))
            y = int(m.group(3))
            if mo:
                return f"{y}-{_pad(mo)}-{_pad(d)}"

        # 4. "November 2025" / "Nov 2025" (month + year only)
        m = _re.search(rf"\b({month_pat})\s+(\d{{4}})\b", q, _re.IGNORECASE)
        if m:
            key = m.group(1).lower()
            mo = MONTHS.get(key, MONTHS.get(key[:3], 0))
            y = int(m.group(2))
            if mo:
                return f"{y}-{_pad(mo)}"

        # 5. Bare 4-digit year (last resort, only if no other year-like date matched)
        m = _re.search(r"\b(20\d{2})\b", q)
        if m:
            return m.group(1)

        return None

    def _neo4j_list_emails_by_date(self, project_id: str,
                                   date_prefix: str) -> list[dict]:
        """
        Direct Neo4j lookup for all emails whose date_time starts with
        date_prefix. Used when the user asks a structural date question
        like "show me the emails on 30/10/2025".

        Returns a list of pseudo-chunk dicts that can be fed into the
        build_chat_user_message path as evidence.
        """
        out = []
        try:
            with self.driver.session() as s:
                rows = s.run("""
                    MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                    WHERE e.date_time STARTS WITH $dp
                    RETURN e.id           as email_id,
                           e.subject      as subject,
                           e.sender_name  as sender_name,
                           e.sender_email as sender_email,
                           e.date_time    as date_time,
                           e.key_info     as body_preview
                    ORDER BY e.date_time ASC
                """, pid=project_id, dp=date_prefix)
                for i, r in enumerate(rows):
                    r = dict(r)
                    # Shape matches what build_chat_user_message expects
                    out.append({
                        "email_id":     r.get("email_id", ""),
                        "attachment_id": "",
                        "filename":     "",
                        "subject":      r.get("subject", "") or "",
                        "sender_name":  r.get("sender_name", "") or "",
                        "sender_email": r.get("sender_email", "") or "",
                        "date_time":    r.get("date_time", "") or "",
                        "chunk_index":  0,
                        "chunk_text":   (
                            f"Subject: {r.get('subject','')}\n"
                            f"Summary: {r.get('body_preview','')}"
                        ),
                        "_score":       1.0,
                        "_source":      "neo4j_date",
                    })
        except Exception as e:
            print(f"  [Chat] Neo4j date lookup error: {e}")
        return out

    def _retrieve(self, project_id: str, question: str, k: int = 20) -> list[dict]:
        """
        Hybrid retrieval:
          0. If question has a specific date (and looks like a list-type query),
             fetch ALL emails for that date from Neo4j — no semantic search.
          1. Otherwise, vector search with optional sender/date filter.
          2. Fall back to unfiltered vector search if filters return nothing.
        """
        q_lower = question.lower()

        # Structural date intent: "show me mails on X", "list emails from X",
        # "what emails on X", or anything with a specific date.
        date_prefix = self._parse_date_from_question(question)
        is_list_intent = any(w in q_lower for w in [
            "show me", "list", "what emails", "which emails",
            "emails on", "mails on", "emails from", "mails from",
            "emails dated", "mails dated", "emails sent on", "mails sent on",
        ])

        # If we have a full date (YYYY-MM-DD) and list intent, go structural.
        if date_prefix and len(date_prefix) == 10 and is_list_intent:
            print(f"  [Chat] Structural date query for {date_prefix}")
            neo_hits = self._neo4j_list_emails_by_date(project_id, date_prefix)
            if neo_hits:
                return neo_hits
            # If Neo4j had nothing, let the vector path run (defensive fallback)

        # Heuristic sender filter — "from X" or "by X"
        sender_filter = None
        m = re.search(r"\b(?:from|by|sent by)\s+([A-Z][a-z]+(?:\s+[A-Z][a-z]+)?)",
                      question)
        if m:
            sender_filter = m.group(1)

        # Vector search
        hits = self.vstore.search(
            project_id, question, k=k,
            sender_filter=sender_filter,
            date_prefix=date_prefix,   # now supports YYYY / YYYY-MM / YYYY-MM-DD
        )

        # If sender/date filter returned nothing, retry without
        if not hits and (sender_filter or date_prefix):
            hits = self.vstore.search(project_id, question, k=k)

        # ── Page-aware boost ──────────────────────────────────────────
        # When the user references a specific page number ("page 8",
        # "on page 2"), force-fetch chunks from that page and prepend
        # them. This ensures page-specific questions always get the
        # right content, even if vector similarity ranked other pages
        # higher.
        #
        # Strategy: try LanceDB column filter first (page_num = N).
        # If that fails (column doesn't exist in older schemas), fall
        # back to fetching extra results and filtering by filename
        # pattern (image_p{N}_ or project_doc_image_p{N}_).
        page_match = re.search(r'\bpage\s*(\d+)\b', q_lower)
        if page_match:
            target_page = int(page_match.group(1))
            try:
                qvec = self.vstore.embedder.embed_one(question)
                if qvec and not all(v == 0 for v in qvec):
                    tbl = self.vstore.db.open_table(self.vstore.ATT_TABLE)
                    page_hits = []
                    
                    # Try column-based filter first
                    try:
                        page_hits = (tbl.search(qvec)
                                        .where(f"project_id = '{project_id}' AND page_num = {target_page}")
                                        .limit(5)
                                        .to_list())
                    except Exception:
                        # Column doesn't exist — fallback to filename pattern
                        all_hits = (tbl.search(qvec)
                                       .where(f"project_id = '{project_id}'")
                                       .limit(30)
                                       .to_list())
                        page_pattern = re.compile(rf"_p{target_page}_")
                        page_hits = [h for h in all_hits
                                     if page_pattern.search(h.get("filename", ""))][:5]
                    
                    if page_hits:
                        existing_keys = {
                            (h.get("attachment_id", ""), h.get("chunk_index", 0))
                            for h in hits
                        }
                        new_page_chunks = []
                        for r in page_hits:
                            key = (r.get("attachment_id", ""), r.get("chunk_index", 0))
                            if key not in existing_keys:
                                r["_score"] = 1.0 / (1.0 + float(r.get("_distance", 0)))
                                new_page_chunks.append(r)
                        if new_page_chunks:
                            hits = new_page_chunks + hits
                            print(f"  [Chat] Page {target_page} boost — "
                                  f"prepended {len(new_page_chunks)} chunk(s)")
            except Exception as e:
                print(f"  [Chat] Page boost failed: {e}")

        # ── Image enrichment (two complementary mechanisms) ─────────────
        #
        # Without this block, image-description chunks routinely lose the
        # ranking battle to email-body chunks that contain the same
        # caption text inline (the captions ARE in the body since they
        # appear right next to the rendered image in Outlook's PDF
        # export). Two fixes — both important:
        #
        # 1. VISUAL INTENT BOOST: when the question explicitly asks to
        #    SEE something, surface image chunks regardless of where they
        #    ranked. "show me the bus stop diagram" should never return
        #    only text.
        #
        # 2. CAPTION-MENTION FOLLOW-UP: when retrieved text chunks
        #    mention "Fig N" or "Figure N", auto-attach the matching
        #    image chunks even if vector search didn't surface them.
        #    Idea: if the answer is going to talk about Fig 3, the user
        #    should see Fig 3.
        hits = self._enrich_with_images(project_id, question, hits, k)

        # ── Project-doc enrichment ────────────────────────────────────
        # Project-level reference documents (specs, work orders, format
        # guides) tend to lose vector-search ranking battles against
        # image-description chunks and email-body chunks for two
        # structural reasons:
        #
        #   1. There are FEWER of them — typically 5-30 chunks across
        #      a corpus where emails/images contribute hundreds.
        #
        #   2. Spec PDFs are often partly Spanish and dense with
        #      domain jargon, so cross-language embedding similarity
        #      against an English query is weaker than against
        #      English email body chunks.
        #
        # The fix is to ALWAYS run a separate project-doc-only vector
        # search and merge the top hits into the result set. This
        # guarantees project docs get fair representation in retrieval
        # whenever the user asks about reference material — without
        # which the answer literally cannot cite them.
        hits = self._enrich_with_project_docs(project_id, question, hits)

        # Same idea applied one level deeper: project doc images
        # (extracted figures from spec PDFs) face the same ranking
        # disadvantage as project doc text. There are usually only a
        # handful of figures per spec, so they easily get drowned out
        # by the larger email-image and email-body corpus. We always
        # surface the top-5 most-similar project-doc images so that
        # visual questions about specs ("show me the ditch profiles")
        # actually return the figures, not just paraphrased text.
        hits = self._enrich_with_project_doc_images(project_id, question, hits)

        return hits

    # Synthetic filename pattern emitted by build_image_graph. Consistent
    # with the regex used in _resolve_citations to detect image kind.
    _IMG_FILENAME_RE = re.compile(r"^image_p\d+_[0-9a-f]+\.png$")

    # Words that signal the user wants to SEE something, not just read
    # about it. Matched case-insensitively against the question.
    _VISUAL_INTENT_RE = re.compile(
        r"\b("
        r"show|see|view|display|render|"
        r"image|images|picture|pictures|photo|photos|"
        r"diagram|diagrams|figure|figures|fig\b|"
        r"chart|charts|map|maps|drawing|drawings|"
        r"illustration|illustrations|illustrate|"
        r"visual|visualize|graphic|graphics|"
        r"screenshot|screenshots"
        r")\b",
        re.IGNORECASE,
    )

    # Pattern to find Figure references inside retrieved chunk text.
    # Matches "Fig 1", "Fig 1:", "Figure 3", "Fig. 2" etc.
    _FIG_MENTION_RE = re.compile(r"\b(?:fig(?:ure)?\.?)\s*(\d+)\b", re.IGNORECASE)

    def _is_image_chunk(self, hit: dict) -> bool:
        """An image chunk is recognized by its synthetic filename pattern."""
        fn = hit.get("filename", "") or ""
        return bool(self._IMG_FILENAME_RE.match(fn))

    def _enrich_with_images(self, project_id: str, question: str,
                            hits: list[dict], k: int) -> list[dict]:
        """
        Apply image-aware re-ranking passes to retrieval results.

        Pass 1 — Visual intent boost:
          If the question contains words like "show", "diagram", "map",
          "figure", reserve the top 3 slots for image chunks already in
          the result set. Handles direct "show me X" queries when image
          chunks are already among top-K.

        Pass 2 — Caption-mention follow-up:
          Scan retrieved text chunks for "Fig N" / "Figure N" mentions.
          For each email referenced in those chunks, pull all of that
          email's image chunks via Neo4j and append any that weren't
          already in `hits`. Handles "rule for platform limits" type
          questions where the answer naturally cites a figure.

        Pass 3 — Visual-intent email expansion:
          When visual intent is detected AND retrieved text chunks come
          from emails that have images, attach those images as well.
          Handles cases like "compare the 2nd and 3rd coverage maps"
          where the images aren't formally captioned as "Fig N" so
          Pass 2 doesn't trigger, but the user clearly wants visual
          content — and the relevant email's images should be surfaced.

        All passes are additive. The result set may grow modestly beyond
        `k`, bounded by total image count in the corpus.
        """
        if not hits:
            return hits

        has_visual_intent = bool(self._VISUAL_INTENT_RE.search(question))

        # ── Pass 1: visual intent boost ────────────────────────────────
        if has_visual_intent:
            image_hits = [h for h in hits if self._is_image_chunk(h)]
            other_hits = [h for h in hits if not self._is_image_chunk(h)]
            if image_hits:
                # Top-3 slots for images, rest for everything else.
                hits = image_hits[:3] + other_hits
                print(f"  [Chat] Visual intent detected — promoted "
                      f"{min(len(image_hits), 3)} image chunk(s) to top")

        # ── Pass 2 + Pass 3: identify emails to enrich with images ─────
        #
        # Two trigger conditions, OR'd together:
        #   - Pass 2: text chunk contains "Fig N" / "Figure N"
        #   - Pass 3: question has visual intent AND we have text chunks
        #     from emails that may have images
        #
        # We pool both triggers into one Neo4j query for efficiency. The
        # query naturally returns nothing for emails that have no images,
        # so we can throw email_ids generously without worrying about
        # noise.
        emails_caption_mention: set[str] = set()  # for log clarity
        emails_visual_intent:   set[str] = set()

        for h in hits:
            if self._is_image_chunk(h):
                continue
            eid = h.get("email_id", "") or ""
            if not eid:
                continue
            chunk_text = h.get("chunk_text", "") or ""
            if self._FIG_MENTION_RE.search(chunk_text):
                emails_caption_mention.add(eid)
            elif has_visual_intent:
                emails_visual_intent.add(eid)

        emails_to_enrich = emails_caption_mention | emails_visual_intent
        if emails_to_enrich:
            existing_image_ids = {
                h.get("attachment_id", "") for h in hits
                if self._is_image_chunk(h)
            }
            added = self._fetch_image_chunks_for_emails(
                project_id,
                list(emails_to_enrich),
                exclude_ids=existing_image_ids,
            )
            if added:
                hits = hits + added
                # Useful diagnostic: tells us which trigger fired
                trigger_desc = []
                if emails_caption_mention:
                    trigger_desc.append(f"{len(emails_caption_mention)} via Fig-mention")
                if emails_visual_intent:
                    trigger_desc.append(f"{len(emails_visual_intent)} via visual-intent")
                print(f"  [Chat] Image enrichment — appended {len(added)} "
                      f"image chunk(s) ({', '.join(trigger_desc)})")

        return hits

    def _fetch_image_chunks_for_emails(self, project_id: str,
                                       email_ids: list[str],
                                       exclude_ids: set[str]) -> list[dict]:
        """
        Build chunk-shaped dicts for every InlineImage of the given
        emails (minus any already-included image_ids). The chunks are
        in the same shape vector_store.search() returns, so downstream
        citation resolution and rendering work without modification.

        We pull from Neo4j (not LanceDB) because Neo4j already has the
        full description + caption text we need to construct chunk_text,
        and we don't need a vector score for these — they're being added
        because of caption-mention semantics, not similarity.
        """
        if not email_ids:
            return []
        try:
            with self.driver.session() as s:
                rows = s.run("""
                    MATCH (i:InlineImage {project_id:$pid})
                    WHERE i.email_id IN $eids
                    OPTIONAL MATCH (e:Email {id:i.email_id})
                    RETURN i.id           as image_id,
                           i.email_id     as email_id,
                           i.sha256       as sha256,
                           i.page_num     as page_num,
                           i.caption      as caption,
                           i.description  as description,
                           e.subject      as subject,
                           e.sender_name  as sender_name,
                           e.sender_email as sender_email,
                           e.date_time    as date_time
                """, pid=project_id, eids=email_ids).data()
        except Exception as e:
            print(f"  [Chat] Image enrichment Neo4j query failed: {e}")
            return []

        out: list[dict] = []
        for r in rows:
            img_id = r.get("image_id", "") or ""
            if not img_id or img_id in exclude_ids:
                continue
            sha       = r.get("sha256", "") or ""
            page      = r.get("page_num", 0) or 0
            caption   = r.get("caption", "") or ""
            desc      = r.get("description", "") or ""
            subject   = r.get("subject", "") or ""
            # Reproduce the same chunk_text format that build_image_graph
            # generates at ingest time, so the model sees consistent
            # structure regardless of how the chunk got into the result.
            chunk_text = self._build_image_chunk_text(
                caption, desc, subject, page
            )
            sha8 = sha[:8] if sha else "00000000"
            out.append({
                "email_id":      r.get("email_id", "") or "",
                "attachment_id": img_id,        # kept under attachment_id for
                                                 # citation router compat
                "image_id":      img_id,
                "filename":      f"image_p{page}_{sha8}.png",
                "chunk_index":   0,
                "chunk_text":    chunk_text,
                "subject":       subject,
                "sender_name":   r.get("sender_name", "") or "",
                "sender_email":  r.get("sender_email", "") or "",
                "date_time":     r.get("date_time", "") or "",
                "modality":      "image",
                "score":         0.0,           # synthetic — no vector match
            })
        return out

    def _enrich_with_project_docs(self, project_id: str,
                                  question: str,
                                  hits: list[dict]) -> list[dict]:
        """
        Force project-doc chunks into retrieval results when relevant.

        Strategy: run a separate vector search against the attachment
        chunks table with a LanceDB filter restricted to
        modality='project_doc'. This bypasses the ranking competition
        between project_docs and the much-larger image+email corpus,
        guaranteeing that if any project-doc content is even modestly
        similar to the user's question, it shows up in the result set.

        Top 3 project-doc chunks are appended to hits regardless of
        their global vector score. The downstream chat prompt sees
        them as additional context, and the citation router classifies
        them by their `project_doc_*` filename pattern.

        We always run this — there's no "is this question about project
        docs?" gate. If the project has no docs, the search returns
        empty and we move on. If a question is unrelated, the
        scoping-by-similarity ensures only weakly-relevant chunks
        come back, and the chat model is good at ignoring them.
        """
        try:
            qvec = self.vstore.embedder.embed_one(question)
            if not qvec or all(v == 0 for v in qvec):
                return hits

            tbl = self.vstore.db.open_table(self.vstore.ATT_TABLE)
            # Filter: this project AND project_doc modality only.
            # No images or attachments — those can already win on
            # their own merits via the main search.
            where = (
                f"project_id = '{project_id}' "
                f"AND modality = 'project_doc'"
            )
            try:
                rows = (tbl.search(qvec)
                           .where(where)
                           .limit(5)
                           .to_list())
            except Exception as e:
                print(f"  [Chat] project-doc search failed: {e}")
                return hits
        except Exception as e:
            print(f"  [Chat] project-doc enrichment setup failed: {e}")
            return hits

        if not rows:
            return hits

        # Skip duplicates — if a project-doc chunk already made it
        # into hits via the main search (rare but possible), don't
        # re-add it.
        existing = {
            (h.get("attachment_id", ""), h.get("chunk_index", 0))
            for h in hits
        }
        new_chunks = []
        for r in rows:
            key = (r.get("attachment_id", ""), r.get("chunk_index", 0))
            if key in existing:
                continue
            # Match the dict shape the main search returns so downstream
            # citation resolution treats it identically. The score is
            # synthesized from _distance for ranking purposes.
            r_distance = float(r.get("_distance", 0))
            r["_score"] = 1.0 / (1.0 + r_distance)
            new_chunks.append(r)

        if new_chunks:
            # PREPEND project-doc chunks (don't append). This is
            # important because:
            #
            # 1. The chat prompt numbers chunks [#1], [#2], ... in
            #    order. Putting project-doc chunks at the top means
            #    they get LOW indices, which the model is more likely
            #    to cite naturally.
            #
            # 2. The citation resolver has a fallback: if the model
            #    writes no explicit [#N] markers, it cites the top-3
            #    chunks. Without prepending, those top-3 are always
            #    image/email chunks, so the project-doc work would be
            #    invisible in the source cards.
            #
            # 3. The model treats earlier chunks as more salient —
            #    moving project docs up nudges the answer to ground
            #    in them rather than skim past.
            hits = new_chunks + hits
            print(f"  [Chat] Project-doc enrichment — prepended "
                  f"{len(new_chunks)} project_doc chunk(s)")
        return hits

    def _enrich_with_project_doc_images(self, project_id: str,
                                        question: str,
                                        hits: list[dict]) -> list[dict]:
        """
        Force project-doc image chunks into retrieval results.

        Same shape as _enrich_with_project_docs but filters by
        modality='project_doc_image' instead. Critical for visual
        questions about specs — without this, "show me the diagrams of
        ditch profiles in the spec" returns email images and text
        chunks because there are typically only ~10-30 spec images
        across a corpus where email images contribute hundreds.

        Top-3 are appended (not prepended) because we already
        prepended project-doc text in the previous pass. Adding more
        prepends here would push email content too far down. The
        chat prompt sees them in positions 4-6, which is still
        prominent enough for the model to consider citing them.
        """
        try:
            qvec = self.vstore.embedder.embed_one(question)
            if not qvec or all(v == 0 for v in qvec):
                return hits

            tbl = self.vstore.db.open_table(self.vstore.ATT_TABLE)
            where = (
                f"project_id = '{project_id}' "
                f"AND modality = 'project_doc_image'"
            )
            try:
                rows = (tbl.search(qvec)
                           .where(where)
                           .limit(5)
                           .to_list())
            except Exception as e:
                print(f"  [Chat] project-doc-image search failed: {e}")
                return hits
        except Exception as e:
            print(f"  [Chat] project-doc-image enrichment setup failed: {e}")
            return hits

        if not rows:
            return hits

        existing = {
            (h.get("attachment_id", ""), h.get("chunk_index", 0))
            for h in hits
        }
        new_chunks = []
        for r in rows:
            key = (r.get("attachment_id", ""), r.get("chunk_index", 0))
            if key in existing:
                continue
            r_distance = float(r.get("_distance", 0))
            r["_score"] = 1.0 / (1.0 + r_distance)
            new_chunks.append(r)

        if new_chunks:
            # Prepend (same reasoning as project_docs: low index +
            # fallback citation visibility). Goes BEFORE the project_doc
            # text chunks because for visual questions the user likely
            # wants the figure first, then the explanatory text.
            hits = new_chunks + hits
            print(f"  [Chat] Project-doc-image enrichment — prepended "
                  f"{len(new_chunks)} project_doc_image chunk(s)")
        return hits

    def _neo4j_augment(self, project_id: str, question: str) -> dict:
        """Pull high-level structured facts from Neo4j to inject as context."""
        q_lower = question.lower()
        out = {}
        try:
            with self.driver.session() as s:
                if any(w in q_lower for w in ["decision", "decide", "approved",
                                              "agreed", "resolved"]):
                    out["decisions"] = [dict(r) for r in s.run("""
                        MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                        MATCH (e)-[:CONTAINS_DECISION]->(d:Decision)
                        RETURN d.description as decision,
                               d.made_by     as made_by,
                               e.subject     as email_subject,
                               e.date_time   as date
                        ORDER BY e.date_time DESC LIMIT 10
                    """, pid=project_id)]

                if any(w in q_lower for w in ["action", "task", "todo",
                                              "assigned", "pending"]):
                    out["actions"] = [dict(r) for r in s.run("""
                        MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                        MATCH (e)-[:HAS_ACTION_ITEM]->(a:ActionItem)
                        RETURN a.task        as task,
                               a.assigned_to as assigned_to,
                               a.deadline    as deadline,
                               e.subject     as email_subject
                        LIMIT 15
                    """, pid=project_id)]

                if any(w in q_lower for w in ["who", "people", "person",
                                              "team", "member", "everyone"]):
                    out["people"] = [dict(r) for r in s.run("""
                        MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                        MATCH (p:Person)-[:MENTIONED_IN|SENT_BY]-(e)
                        WITH p, count(e) as mentions
                        RETURN DISTINCT p.name as name,
                                        p.email as email,
                                        p.role as role,
                                        mentions
                        ORDER BY mentions DESC LIMIT 20
                    """, pid=project_id)]

                if any(w in q_lower for w in ["query", "question", "issue",
                                              "problem", "pending", "open"]):
                    out["queries"] = [dict(r) for r in s.run("""
                        MATCH (e:Email)-[:BELONGS_TO]->(:Project {id:$pid})
                        MATCH (e)-[:RAISES_QUERY]->(q:Query)
                        RETURN q.question  as question,
                               q.raised_by as raised_by,
                               q.status    as status,
                               e.subject   as email_subject
                        LIMIT 15
                    """, pid=project_id)]
        except Exception as e:
            print(f"  [Chat] Neo4j augment error: {e}")
        return out

    # ── Chat image analysis (user-uploaded images at query time) ────────
    # QC intent detection — keywords that signal the user wants
    # annotation verification, not just image description.
    _QC_INTENT_RE = re.compile(
        r"\b("
        r"compare|verify|check|correct|incorrect|wrong|"
        r"QC|quality.?control|review|validate|"
        r"annotation|annotated|marking|marked|label|"
        r"bounding.?box|box|highlight|"
        r"miss(?:ed|ing)|false|extra|"
        r"accuracy|assessment"
        r")\b",
        re.IGNORECASE,
    )

    def _is_qc_question(self, question: str) -> bool:
        """Detect whether the user is asking for annotation QC/verification."""
        matches = self._QC_INTENT_RE.findall(question)
        return len(matches) >= 1

    def _analyze_chat_images(self, question: str,
                             images: list[dict]) -> list[str]:
        """
        Analyze user-uploaded images at chat time using the VLM.

        Each image dict has: data_b64, mime_type, filename.
        Returns a list of text descriptions (one per image).
        The descriptions are used to:
          1. Augment the retrieval query (better vector search)
          2. Inject into the chat prompt so the text-only LLM
             knows what the user uploaded

        Automatically detects QC-style questions (compare, verify,
        check annotations) and switches to a detailed per-annotation
        prompt with higher token limits.
        """
        if not images:
            return []

        # Detect QC intent to choose prompt and token budget
        is_qc = self._is_qc_question(question)
        if is_qc:
            print(f"  [ChatVLM] QC intent detected — using detailed annotation prompt")
            prompt_template = CHAT_IMAGE_QC_PROMPT
            max_tokens = 1024
        else:
            prompt_template = CHAT_IMAGE_PROMPT
            max_tokens = 512

        descriptions = []
        for i, img in enumerate(images):
            png_b64 = img.get("data_b64", "")
            if not png_b64:
                continue

            prompt = prompt_template.format(
                question=(question or "Describe this image")[:500],
            )

            description = ""

            # Gemini path
            if isinstance(self.llm_vis, GeminiProvider) and self.llm_vis._client:
                try:
                    from google.genai import types as gtypes
                    img_bytes = base64.b64decode(png_b64)
                    mime = img.get("mime_type", "image/png") or "image/png"
                    response = self.llm_vis._client.models.generate_content(
                        model    = self.llm_vis.model,
                        contents = [
                            gtypes.Part.from_bytes(data=img_bytes, mime_type=mime),
                            prompt,
                        ],
                        config = gtypes.GenerateContentConfig(
                            temperature=0.1, max_output_tokens=max_tokens,
                        ),
                    )
                    description = (response.text or "").strip()
                except Exception as e:
                    print(f"  [ChatVLM/Gemini] image {i+1}: {e}")

            # Ollama path
            if not description and isinstance(self.llm_vis, OllamaProvider):
                try:
                    r = requests.post(
                        f"{self.llm_vis.url}/api/chat",
                        json={
                            "model":    self.llm_vis.model,
                            "messages": [{
                                "role":    "user",
                                "content": prompt,
                                "images":  [png_b64],
                            }],
                            "stream":     False,
                            "keep_alive": "30m",
                            "options": {
                                "temperature": 0.1,
                                "num_predict": max_tokens,
                            },
                        },
                        timeout=240 if is_qc else 180,
                    )
                    if r.ok:
                        result = r.json().get("message", {}).get("content", "")
                        if result:
                            result = re.sub(r"<think>.*?</think>", "", result,
                                            flags=re.DOTALL | re.IGNORECASE).strip()
                            description = result
                    else:
                        print(f"  [ChatVLM/Ollama] image {i+1}: HTTP {r.status_code}")
                except requests.Timeout:
                    print(f"  [ChatVLM/Ollama] image {i+1}: timeout")
                except Exception as e:
                    print(f"  [ChatVLM/Ollama] image {i+1}: {e}")

            if description:
                fname = img.get("filename", "") or f"uploaded_image_{i+1}"
                print(f"  [ChatVLM] Image {i+1} ({fname}): "
                      f"{description[:80]}...")
                descriptions.append(description)
            else:
                print(f"  [ChatVLM] Image {i+1}: VLM returned empty")

        return descriptions

    def chat_query(self, project_id: str, question: str,
                   history: list = None, images: list = None) -> dict:
        """Main chat entry point. Returns {answer, history, sources}."""
        history = history or []
        if len(history) > MAX_HISTORY_TURNS * 2:
            history = history[-MAX_HISTORY_TURNS * 2:]

        # ── Smart Route: try to answer without LLM ──────────────────
        if self.enhancements and not images:
            routed = self.enhancements.smart_route(project_id, question)
            if routed:
                routed["history"] = history + [
                    {"role": "user",      "content": question},
                    {"role": "assistant", "content": routed["answer"]},
                ]
                return routed

        # ── Analyze uploaded images (if any) ────────────────────────
        image_descriptions = []
        if images:
            print(f"  [Chat] Analyzing {len(images)} user-uploaded image(s)...")
            image_descriptions = self._analyze_chat_images(question, images)

        # ── Build augmented query for retrieval ─────────────────────
        # Combine user question + VLM descriptions so vector search
        # picks up visual details the user didn't type. For example:
        # question="What spec does this follow?" + VLM="trapezoidal
        # ditch profile with embankment lines" → much richer query.
        retrieval_query = question
        if image_descriptions:
            augmentation = " ".join(image_descriptions)
            # Cap augmentation to avoid overwhelming the embedding
            retrieval_query = f"{question} {augmentation[:500]}"
            print(f"  [Chat] Augmented retrieval query: "
                  f"{retrieval_query[:120]}...")

        # Retrieve — k=8 balances quality vs speed.
        # 8 well-ranked chunks provide enough context while keeping
        # prompt size small enough for fast generation (~15-20s).
        # Use hybrid retrieval (vector + graph expansion) if available.
        if self.enhancements:
            chunks = self.enhancements.enhanced_retrieve(
                project_id, retrieval_query, k=8
            )
        else:
            chunks = self._retrieve(project_id, retrieval_query, k=8)
        neo4j_facts = self._neo4j_augment(project_id, question)

        if not chunks and not neo4j_facts:
            return {
                "answer":  ("No data found for this project. "
                           "Please click ⚡ Generate KG first to build the knowledge graph."),
                "history": history,
                "sources": [],
            }

        # Build message
        user_msg = build_chat_user_message(question, chunks,
                                           image_descriptions=image_descriptions)

        # Append Neo4j facts as an extra section (not part of numbered chunks)
        if neo4j_facts:
            user_msg += "\n\nAdditional structured facts (not citable):\n"
            user_msg += json.dumps(neo4j_facts, indent=2, default=str)[:2000]

        # LLM call with history + system.
        # qwen2.5:14b is a non-reasoning model — no <think> overhead.
        # With k=8 chunks and 800 num_predict, responses arrive in 15-25s.
        system_msg = {"role": "system", "content": CHAT_SYSTEM_MSG}
        messages_for_llm = [system_msg] + history

        answer, _ = self.llm.generate(
            user_msg, timeout=120, history=messages_for_llm
        )
        if not answer:
            answer = (
                "The model took too long to respond on this question. "
                "Try rephrasing it more specifically, or break it into "
                "smaller follow-up questions."
            )
        # Resolve citations → source emails
        sources = self._resolve_citations(answer.strip(), chunks, project_id)

        # Enrich sources with provenance paths (graph context)
        if self.enhancements:
            sources = self.enhancements.enrich_response(
                project_id, {"sources": sources}
            ).get("sources", sources)

        # Update history (clean — no chunk data, just Q+A)
        new_history = history + [
            {"role": "user",      "content": question},
            {"role": "assistant", "content": answer.strip()},
        ]
        if len(new_history) > MAX_HISTORY_TURNS * 2:
            new_history = new_history[-MAX_HISTORY_TURNS * 2:]

        return {
            "answer":  answer.strip(),
            "history": new_history,
            "sources": sources,
        }

    def chat_query_stream(self, project_id: str, question: str,
                          history: list = None, images: list = None):
        """SSE-style streaming chat. Yields 'data:{json}\\n\\n' frames."""
        history = history or []
        if len(history) > MAX_HISTORY_TURNS * 2:
            history = history[-MAX_HISTORY_TURNS * 2:]

        # ── Analyze uploaded images (if any) ────────────────────────
        image_descriptions = []
        if images:
            print(f"  [ChatStream] Analyzing {len(images)} user-uploaded image(s)...")
            image_descriptions = self._analyze_chat_images(question, images)

        # Build augmented retrieval query
        retrieval_query = question
        if image_descriptions:
            augmentation = " ".join(image_descriptions)
            retrieval_query = f"{question} {augmentation[:500]}"

        chunks      = self._retrieve(project_id, retrieval_query, k=10)
        neo4j_facts = self._neo4j_augment(project_id, question)

        if not chunks and not neo4j_facts:
            yield (f"data:{json.dumps({'chunk': 'No data found for this project. Generate the KG first.'})}\n\n")
            yield (f"data:{json.dumps({'done': True, 'sources': [], 'history': history})}\n\n")
            return

        user_msg = build_chat_user_message(question, chunks,
                                           image_descriptions=image_descriptions)
        if neo4j_facts:
            user_msg += "\n\nAdditional structured facts (not citable):\n"
            user_msg += json.dumps(neo4j_facts, indent=2, default=str)[:2000]

        system_msg = {"role": "system", "content": CHAT_SYSTEM_MSG}

        # Non-Ollama: fall back to non-streaming
        if not isinstance(self.llm, OllamaProvider):
            result = self.chat_query(project_id, question, history, images)
            yield f"data:{json.dumps({'chunk': result['answer']})}\n\n"
            yield (f"data:{json.dumps({'done': True, 'sources': result['sources'], 'history': result['history']})}\n\n")
            return

        messages = [system_msg] + history + [{"role": "user", "content": user_msg}]

        full_answer = ""
        for chunk in self.llm.generate_stream(messages, timeout=120):
            full_answer += chunk
            yield f"data:{json.dumps({'chunk': chunk})}\n\n"

        sources = self._resolve_citations(full_answer.strip(), chunks, project_id)
        new_history = history + [
            {"role": "user",      "content": question},
            {"role": "assistant", "content": full_answer.strip()},
        ]
        if len(new_history) > MAX_HISTORY_TURNS * 2:
            new_history = new_history[-MAX_HISTORY_TURNS * 2:]

        yield (f"data:{json.dumps({'done': True, 'sources': sources, 'history': new_history})}\n\n")

    # ── Citation resolution ──────────────────────────────────────────────────
    def _resolve_citations(self, answer: str, chunks: list[dict],
                           project_id: str) -> list[dict]:
        """
        Extract document names and page numbers from the answer.
        Fallback: if no explicit citations, return all referenced chunks.

        Returns a list of source dicts where each entry is one of:
          - kind="email"      — chunk was from email body text
          - kind="attachment" — chunk was from a PDF/DOCX/XLSX attachment
          - kind="image"      — chunk was from a PDF-inline image (vision-described)

        Sources are deduplicated within their kind (one card per email,
        one card per attachment, one card per image) and ordered by first
        citation in the answer.

        Detection rules:
          - filename matches `image_p\\d+_[0-9a-f]+\\.png` → image chunk
          - non-empty filename or attachment_id (and not an image) → attachment
          - otherwise → email body chunk
        """
        cited_ids = set()
        for m in re.finditer(r"\[#(\d+)\]", answer):
            cited_ids.add(int(m.group(1)))

        # If no explicit citations, show top 3 chunks as fallback sources
        if not cited_ids and chunks:
            cited_ids = set(range(1, min(4, len(chunks) + 1)))

        # Walk cited chunks IN ORDER, classify each, and collect deduped keys.
        seen_email_ids       = set()
        seen_attachment_keys = set()  # (email_id, filename) tuples
        seen_image_ids       = set()  # image UUIDs
        ordered_emails       = []     # [email_id, ...]
        ordered_attachments  = []     # [(email_id, filename), ...]
        ordered_images       = []     # [image_id, ...]

        # Synthetic filename pattern used by build_image_graph when storing
        # image-description chunks via upsert_attachment_chunks. Detecting
        # this pattern is how we route an image chunk to its own source kind.
        IMG_FILENAME_RE = re.compile(r"^image_p\d+_[0-9a-f]+\.png$")

        # Synthetic filename pattern used by build_project_doc_images_graph.
        # `project_doc_image_p<N>_<sha8>.png` — the explicit `project_doc_image_`
        # prefix distinguishes it from email images and from project doc
        # text chunks.
        PDIMG_FILENAME_RE = re.compile(r"^project_doc_image_p\d+_[0-9a-f]+\.png$")

        # Synthetic filename pattern used by build_project_docs_graph (text).
        # `project_doc_<sha8>_<originalfilename>` — the prefix uniquely
        # identifies a project-level reference document chunk. Note: this
        # MUST be checked AFTER PDIMG_FILENAME_RE because text chunks
        # share the `project_doc_` prefix with image chunks.
        PDOC_FILENAME_RE = re.compile(r"^project_doc_[0-9a-f]+_")

        seen_project_doc_ids       = set()
        seen_project_doc_image_ids = set()
        ordered_project_docs       = []  # [doc_id, ...] in citation order
        ordered_project_doc_images = []  # [pdimg_id, ...] in citation order

        for idx in sorted(cited_ids):
            if not (1 <= idx <= len(chunks)):
                continue
            ch = chunks[idx - 1]
            eid      = ch.get("email_id", "") or ""
            att_id   = ch.get("attachment_id", "") or ""
            filename = ch.get("filename", "") or ""

            # ── Project doc IMAGE chunk? ─────────────────────────────────
            # Must come BEFORE the project_doc text branch because both
            # patterns start with `project_doc_`. The image one has the
            # more specific `project_doc_image_p<N>_` prefix.
            is_project_doc_image = bool(
                filename and PDIMG_FILENAME_RE.match(filename)
            )
            if is_project_doc_image:
                if att_id and att_id not in seen_project_doc_image_ids:
                    seen_project_doc_image_ids.add(att_id)
                    ordered_project_doc_images.append(att_id)
                continue

            # ── Project document TEXT chunk? ─────────────────────────────
            # Check before email/attachment/image because project docs share
            # the attachment table schema (attachment_id holds the doc UUID).
            # The synthetic filename prefix is the discriminator.
            is_project_doc = bool(filename and PDOC_FILENAME_RE.match(filename))
            if is_project_doc:
                if att_id and att_id not in seen_project_doc_ids:
                    seen_project_doc_ids.add(att_id)
                    ordered_project_docs.append(att_id)
                continue

            # ── Email image chunk? ──────────────────────────────────────
            # Image chunks ride the attachment table (same schema), so the
            # filename pattern is our signal. The attachment_id field
            # holds the image UUID (set in build_image_graph).
            is_image = bool(filename and IMG_FILENAME_RE.match(filename))

            if is_image:
                if att_id and att_id not in seen_image_ids:
                    seen_image_ids.add(att_id)
                    ordered_images.append(att_id)
                continue

            # ── Attachment chunk? ───────────────────────────────────────
            is_attachment = bool(att_id) or bool(filename)
            if is_attachment:
                key = (eid, filename)
                if key not in seen_attachment_keys:
                    seen_attachment_keys.add(key)
                    ordered_attachments.append(key)
                continue

            # ── Email body chunk ───────────────────────────────────────
            if eid and eid not in seen_email_ids:
                seen_email_ids.add(eid)
                ordered_emails.append(eid)

        if not (ordered_emails or ordered_attachments or ordered_images
                or ordered_project_docs or ordered_project_doc_images):
            return []

        sources: list[dict] = []
        try:
            with self.driver.session() as s:
                # ── Email sources ────────────────────────────────────────
                for eid in ordered_emails[:5]:
                    rows = s.run("""
                        MATCH (e:Email {id:$eid})-[:BELONGS_TO]->(:Project {id:$pid})
                        RETURN e.id           as id,
                               e.subject      as subject,
                               e.sender_name  as sender_name,
                               e.sender_email as sender_email,
                               e.date_time    as date_time,
                               e.key_info     as body_preview,
                               e.email_type   as email_type
                        LIMIT 1
                    """, eid=eid, pid=project_id).data()
                    if rows:
                        r = rows[0]
                        # Pull associated InlineImages so the frontend can
                        # render them inline within the email body text
                        # (matching "Fig 1:" / "Fig 2:" mentions to the
                        # 1st / 2nd image by page+index order). Without
                        # this, the email body card shows captions like
                        # "Fig 1: Incorrect delineation..." with empty
                        # space below — the user knows there should be
                        # an image but can't see it without expanding
                        # a separate image source card.
                        try:
                            img_rows = s.run("""
                                MATCH (i:InlineImage {project_id:$pid,
                                                      email_id:$eid})
                                RETURN i.id          as id,
                                       i.page_num    as page_num,
                                       i.sha256      as sha256,
                                       i.caption     as caption
                                ORDER BY i.page_num
                            """, pid=project_id, eid=eid).data()
                        except Exception:
                            img_rows = []
                        inline_images = [
                            {
                                "id":       ir.get("id", ""),
                                "page_num": ir.get("page_num", 0) or 0,
                                "sha256":   ir.get("sha256", "") or "",
                                "caption":  ir.get("caption", "") or "",
                            }
                            for ir in img_rows
                            if ir.get("id")
                        ]
                        sources.append({
                            "kind":          "email",
                            "id":            r.get("id", ""),
                            "subject":       r.get("subject", ""),
                            "sender_name":   r.get("sender_name", ""),
                            "sender_email":  r.get("sender_email", ""),
                            "date":          (r.get("date_time", "") or "")[:10],
                            "body_preview":  r.get("body_preview", ""),
                            "email_type":    r.get("email_type", ""),
                            "inline_images": inline_images,
                        })

                # ── Attachment sources ───────────────────────────────────
                for (eid, filename) in ordered_attachments[:5]:
                    rows = s.run("""
                        MATCH (d:DocumentContent {project_id:$pid,
                                                  email_id:$eid,
                                                  filename:$fn})
                        OPTIONAL MATCH (e:Email {id:$eid})
                        RETURN d.filename      as filename,
                               d.document_type as document_type,
                               d.summary       as summary,
                               d.text_preview  as text_preview,
                               d.char_count    as char_count,
                               e.subject       as parent_subject,
                               e.date_time     as parent_date,
                               e.sender_name   as parent_sender_name,
                               e.sender_email  as parent_sender_email
                        LIMIT 1
                    """, pid=project_id, eid=eid, fn=filename).data()
                    if rows:
                        r = rows[0]
                        att_fn = r.get("filename", filename)
                        sources.append({
                            "kind":            "attachment",
                            "email_id":        eid,
                            "filename":        att_fn,
                            "document_type":   r.get("document_type", ""),
                            "summary":         r.get("summary", ""),
                            "text_preview":    r.get("text_preview", ""),
                            "char_count":      r.get("char_count", 0) or 0,
                            "file_size":       r.get("char_count", 0) or 0,
                            "parent_subject":  r.get("parent_subject", ""),
                            "parent_sender":   r.get("parent_sender_name") or r.get("parent_sender_email", ""),
                            "parent_date":     (r.get("parent_date", "") or "")[:10],
                            "view_url":        f"/projects/{project_id}/email/{eid}/attachment/{att_fn}",
                        })
                    else:
                        sources.append({
                            "kind":         "attachment",
                            "email_id":     eid,
                            "filename":     filename,
                            "document_type": "",
                            "summary":      "",
                            "text_preview": "",
                            "char_count":   0,
                            "parent_subject": "",
                            "parent_sender": "",
                            "parent_date":  "",
                        })
                # ── Image sources ────────────────────────────────────────
                # InlineImage nodes carry the description we generated in
                # build_image_graph. We also pull the parent email's
                # subject/sender/date so the card can show context.
                for img_id in ordered_images[:5]:
                    rows = s.run("""
                        MATCH (i:InlineImage {id:$iid, project_id:$pid})
                        OPTIONAL MATCH (e:Email {id:i.email_id})
                        RETURN i.id           as id,
                               i.email_id     as email_id,
                               i.page_num     as page_num,
                               i.caption      as caption,
                               i.description  as description,
                               i.sha256       as sha256,
                               e.subject      as parent_subject,
                               e.date_time    as parent_date,
                               e.sender_name  as parent_sender_name,
                               e.sender_email as parent_sender_email
                        LIMIT 1
                    """, iid=img_id, pid=project_id).data()
                    if rows:
                        r = rows[0]
                        iid = r.get("id", img_id)
                        sources.append({
                            "kind":           "image",
                            "id":             iid,
                            "email_id":       r.get("email_id", ""),
                            "page_num":       r.get("page_num", 0),
                            "caption":        r.get("caption", ""),
                            "description":    r.get("description", ""),
                            "sha256":         r.get("sha256", ""),
                            "parent_subject": r.get("parent_subject", ""),
                            "parent_sender":  r.get("parent_sender_name") or r.get("parent_sender_email", ""),
                            "parent_date":    (r.get("parent_date", "") or "")[:10],
                            "view_url":       f"/projects/{project_id}/image/{iid}",
                        })
                    else:
                        # InlineImage missing in Neo4j (rare — generation
                        # failed for this image). Still emit a stub so the
                        # citation isn't silently dropped.
                        sources.append({
                            "kind":           "image",
                            "id":             img_id,
                            "email_id":       "",
                            "page_num":       0,
                            "caption":        "",
                            "description":    "",
                            "sha256":         "",
                            "parent_subject": "",
                            "parent_sender":  "",
                            "parent_date":    "",
                        })

                # ── Project document sources ─────────────────────────────
                # ProjectDocument nodes carry filename, sha, size, and a
                # text preview. The frontend builds /api/project-doc/<pid>/<id>
                # for the download button.
                for doc_id in ordered_project_docs[:5]:
                    rows = s.run("""
                        MATCH (d:ProjectDocument {id:$did, project_id:$pid})
                        RETURN d.id           as id,
                               d.filename     as filename,
                               d.sha256       as sha256,
                               d.file_size    as file_size,
                               d.text_preview as text_preview,
                               d.char_count   as char_count
                        LIMIT 1
                    """, did=doc_id, pid=project_id).data()
                    if rows:
                        r = rows[0]
                        did = r.get("id", doc_id)
                        sources.append({
                            "kind":         "project_doc",
                            "id":           did,
                            "filename":     r.get("filename", ""),
                            "sha256":       r.get("sha256", ""),
                            "file_size":    r.get("file_size", 0) or 0,
                            "text_preview": r.get("text_preview", ""),
                            "char_count":   r.get("char_count", 0) or 0,
                            "view_url":     f"/projects/{project_id}/project-doc/{did}",
                        })
                    else:
                        # ProjectDocument missing — emit a stub so the
                        # citation isn't silently dropped.
                        sources.append({
                            "kind":         "project_doc",
                            "id":           doc_id,
                            "filename":     "(unknown)",
                            "sha256":       "",
                            "file_size":    0,
                            "text_preview": "",
                            "char_count":   0,
                        })

                # ── Project doc image sources ────────────────────────────
                # ProjectDocImage nodes carry the description we generated
                # in Phase 2.6 plus parent ProjectDocument metadata so the
                # UI can show "Fig X from <Spec>". The frontend builds
                # /api/project-doc-image/<pid>/<id> for the thumbnail.
                for pdimg_id in ordered_project_doc_images[:5]:
                    rows = s.run("""
                        MATCH (i:ProjectDocImage {id:$iid, project_id:$pid})
                        OPTIONAL MATCH (d:ProjectDocument {id:i.project_doc_id})
                        RETURN i.id              as id,
                               i.project_doc_id  as project_doc_id,
                               i.page_num        as page_num,
                               i.caption         as caption,
                               i.description     as description,
                               i.sha256          as sha256,
                               d.filename        as parent_filename
                        LIMIT 1
                    """, iid=pdimg_id, pid=project_id).data()
                    if rows:
                        r = rows[0]
                        pdimgid = r.get("id", pdimg_id)
                        sources.append({
                            "kind":            "project_doc_image",
                            "id":              pdimgid,
                            "project_doc_id":  r.get("project_doc_id", ""),
                            "page_num":        r.get("page_num", 0),
                            "caption":         r.get("caption", "") or "",
                            "description":     r.get("description", "") or "",
                            "sha256":          r.get("sha256", "") or "",
                            "parent_filename": r.get("parent_filename", "") or "",
                            "view_url":        f"/projects/{project_id}/project-doc-image/{pdimgid}",
                        })
                    else:
                        # Stub so citation isn't dropped silently
                        sources.append({
                            "kind":            "project_doc_image",
                            "id":              pdimg_id,
                            "project_doc_id":  "",
                            "page_num":        0,
                            "caption":         "",
                            "description":     "",
                            "sha256":          "",
                            "parent_filename": "(unknown)",
                        })
        except Exception as e:
            print(f"  [Chat] Citation resolve error: {e}")

        n_email = sum(1 for s in sources if s.get("kind") == "email")
        n_att   = sum(1 for s in sources if s.get("kind") == "attachment")
        n_img   = sum(1 for s in sources if s.get("kind") == "image")
        n_pdoc  = sum(1 for s in sources if s.get("kind") == "project_doc")
        n_pdimg = sum(1 for s in sources if s.get("kind") == "project_doc_image")
        print(f"  [Chat] Citations: {len(cited_ids)} marks → "
              f"{n_email} email + {n_att} attachment + "
              f"{n_img} image + {n_pdoc} project_doc + "
              f"{n_pdimg} project_doc_image source(s)")
        return sources









