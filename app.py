"""
DCIL Mail KG  —  UI Server (Flask proxy)
=========================================
v3.1 (Folder Ingest) — replaces the Windows-agent push model with a
filesystem-based ingest.

What this file does:
  - Serves templates/index.html at /
  - Proxies auth + project + graph + chat requests to the FastAPI backend
    (adding the bearer token that the browser sent)
  - Forwards ingest requests to the backend's folder-scan endpoint

What it NO LONGER does (v3.0 → v3.1):
  - No more agent health probing
  - No more per-user agent URL cache
  - No more push-to-backend fanout
  - No more push timeouts / retries / enqueue fallback
  - No more /api/agent_attachment proxying through a Windows machine

The Windows agent path is archived under windows_agent/ for reference
but is not part of the active pipeline.
"""
from flask import Flask, request, jsonify, Response, render_template, stream_with_context
from flask_cors import CORS
import requests as http
import os

app = Flask(__name__, template_folder="templates")
CORS(app)

BACKEND = os.environ.get("DCIL_BACKEND", "http://localhost:8000")


# ──────────────────────────────────────────────────────────────
#  Small helpers
# ──────────────────────────────────────────────────────────────

def _auth_headers():
    """Forward the browser's Authorization header to the backend."""
    token = request.headers.get("Authorization", "")
    return {"Authorization": token} if token else {}


def _proxy_json(method: str, path: str, **kwargs):
    """
    Generic pass-through for JSON endpoints. The target URL is
    f'{BACKEND}{path}'. Any **kwargs are forwarded to requests.request.

    The default 60s budget is fine for cheap endpoints (auth, project list,
    status). LLM-backed endpoints (chat, generate kickoff) need more —
    pass `timeout=NNN` explicitly via kwargs to override.
    """
    url = f"{BACKEND}{path}"
    headers = {**_auth_headers(), **kwargs.pop("headers", {})}
    timeout = kwargs.pop("timeout", 60)
    try:
        r = http.request(method, url, headers=headers, timeout=timeout, **kwargs)
    except Exception as e:
        return jsonify({"error": f"Backend unreachable: {e}"}), 502
    try:
        return jsonify(r.json()), r.status_code
    except Exception:
        return Response(r.content, status=r.status_code,
                        content_type=r.headers.get("Content-Type", "text/plain"))


# ══════════════════════════════════════════════════════════════
#  Home
# ══════════════════════════════════════════════════════════════

@app.route("/")
def home():
    return render_template("index.html")


@app.route("/chat")
def chat_ui():
    """Client-facing chat interface. The existing index.html at / is the
    full admin/dev console; /chat is the streamlined chat-only experience
    for non-technical users to query already-generated projects."""
    return render_template("chat.html")


# ══════════════════════════════════════════════════════════════
#  AUTH
# ══════════════════════════════════════════════════════════════

@app.route("/api/auth/register", methods=["POST"])
def register():
    return _proxy_json("POST", "/auth/register", json=request.get_json())


@app.route("/api/auth/login", methods=["POST"])
def login():
    return _proxy_json("POST", "/auth/login", json=request.get_json())


@app.route("/api/auth/me", methods=["GET"])
def me():
    return _proxy_json("GET", "/auth/me")


# ══════════════════════════════════════════════════════════════
#  PROJECTS
# ══════════════════════════════════════════════════════════════

@app.route("/api/projects", methods=["GET"])
def list_projects():
    return _proxy_json("GET", "/projects")


@app.route("/api/projects", methods=["POST"])
def create_project():
    return _proxy_json("POST", "/projects", json=request.get_json())


@app.route("/api/projects/<pid>", methods=["DELETE"])
def delete_project(pid):
    return _proxy_json("DELETE", f"/projects/{pid}")


@app.route("/api/projects/create-with-upload", methods=["POST"])
def create_project_with_upload():
    """
    Multipart passthrough for project creation + file upload.
    Forwards all form fields and files to the backend as-is.
    """
    # Collect form data (non-file fields)
    form_data = {}
    for key in request.form:
        values = request.form.getlist(key)
        if len(values) == 1:
            form_data[key] = values[0]
        # For repeated fields like 'types', we send them as multiple tuples

    # Build the multipart payload for requests library
    # requests needs: data={...} for form fields, files=[...] for files
    multi_data = []
    for key in request.form:
        for val in request.form.getlist(key):
            multi_data.append((key, (None, val)))

    # Collect all file fields
    file_fields = []
    for key in request.files:
        for f in request.files.getlist(key):
            if f.filename:
                file_fields.append((key, (f.filename, f.stream, f.content_type)))

    if not file_fields:
        return jsonify({"error": "No files provided"}), 400

    # Merge: form fields as tuples + file fields as tuples
    all_fields = multi_data + file_fields

    try:
        r = http.post(
            f"{BACKEND}/projects/create-with-upload",
            headers=_auth_headers(),
            files=all_fields,
            timeout=300,
        )
    except Exception as e:
        return jsonify({"error": f"Backend unreachable: {e}"}), 502
    try:
        return jsonify(r.json()), r.status_code
    except Exception:
        return Response(r.content, status=r.status_code)


# ──────────────────────────────────────────────────────────────
#  COMPATIBILITY STUBS (v3.0 UI still in use)
# ──────────────────────────────────────────────────────────────
# The existing frontend (index.html) was built for the Windows-agent
# push model and calls these endpoints. In v3.1 they no longer have
# any effect. We return 200 with a friendly no-op body so the browser
# doesn't spam the log with 404s while the frontend is being rewritten.

@app.route("/api/auth/agent-url", methods=["PUT", "GET"])
def agent_url_compat():
    """No-op: v3.1 does not use a Windows agent. Kept to avoid 404
    spam from the v3.0 UI until the frontend is updated."""
    return jsonify({"ok": True, "note": "agent-url is obsolete in v3.1"}), 200


@app.route("/api/ingest", methods=["POST"])
def ingest_compat():
    """v3.0's push-model ingest. Returns a clear error so the UI can
    surface something meaningful rather than a 404."""
    return jsonify({
        "error":   "push-model ingest removed in v3.1",
        "message": ("The Outlook-agent push endpoint has been removed. "
                   "Use /api/ingest-folder/<pid> with a filesystem "
                   "root path instead."),
    }), 410  # 410 Gone — correct semantic


# ══════════════════════════════════════════════════════════════
#  INGEST (new v3.1 — folder-based)
# ══════════════════════════════════════════════════════════════

@app.route("/api/ingest-folder/<pid>", methods=["POST"])
def ingest_folder(pid):
    """
    Trigger a folder scan + ingest. Body:
      { "root_path": "/run/user/1000/gvfs/smb-share:.../Email_Records",
        "only_folders": ["05Mar2026", "06Mar2026"]   ← optional filter
      }
    """
    body = request.get_json() or {}
    url  = f"{BACKEND}/projects/{pid}/ingest-from-folder"
    # Filesystem scanning can be slow on SMB — give it a generous budget.
    try:
        r = http.post(url, json=body, headers=_auth_headers(), timeout=600)
    except Exception as e:
        return jsonify({"error": f"Backend unreachable: {e}"}), 502
    try:
        d = r.json()
    except Exception:
        return Response(r.content, status=r.status_code)

    if r.ok:
        print(f"  [Ingest] {body.get('root_path', '?')} "
              f"-> stored {d.get('emails_stored', 0)} email(s), "
              f"{d.get('attachments_stored', 0)} attachment(s), "
              f"skipped {d.get('skipped_duplicates', 0)} duplicate(s)")
    else:
        print(f"  [Ingest] Failed: HTTP {r.status_code} {d}")

    return jsonify(d), r.status_code


@app.route("/api/preview-folder/<pid>", methods=["POST"])
def preview_folder(pid):
    """Dry-run scan without storing. Frontend can show a 'what will be
    ingested' list to the user before they commit."""
    return _proxy_json(
        "POST",
        f"/projects/{pid}/preview-folder",
        json=request.get_json() or {},
    )


# ══════════════════════════════════════════════════════════════
#  GENERATE + STATUS + GRAPH
# ══════════════════════════════════════════════════════════════

@app.route("/api/generate/<pid>", methods=["POST"])
def generate(pid):
    return _proxy_json("POST", f"/projects/{pid}/generate")


@app.route("/api/add-files/<pid>", methods=["POST"])
def add_files(pid):
    """Add files to existing project — forwards to create-with-upload with project_id."""
    multi_data = [("project_id", (None, pid))]
    for key in request.form:
        for val in request.form.getlist(key):
            multi_data.append((key, (None, val)))
    file_fields = []
    for key in request.files:
        for f in request.files.getlist(key):
            if f.filename:
                file_fields.append((key, (f.filename, f.stream, f.content_type)))
    if not file_fields:
        return jsonify({"error": "No files provided"}), 400
    all_fields = multi_data + file_fields
    try:
        r = http.post(f"{BACKEND}/projects/create-with-upload",
                      headers=_auth_headers(), files=all_fields, timeout=300)
    except Exception as e:
        return jsonify({"error": f"Backend unreachable: {e}"}), 502
    try:
        return jsonify(r.json()), r.status_code
    except Exception:
        return Response(r.content, status=r.status_code)


@app.route("/api/files/<pid>", methods=["GET"])
def list_project_files(pid):
    return _proxy_json("GET", f"/projects/{pid}/files")


@app.route("/api/doc-types", methods=["GET"])
def get_doc_types():
    return _proxy_json("GET", "/doc-types")


@app.route("/api/project-doc/<pid>/<doc_id>", methods=["DELETE"])
def delete_project_doc(pid, doc_id):
    """Delete a single project document and all its derived data."""
    return _proxy_json("DELETE", f"/projects/{pid}/project-doc/{doc_id}")


@app.route("/api/email/<pid>/<eid>", methods=["DELETE"])
def delete_email(pid, eid):
    """Delete a single email and all its derived data."""
    return _proxy_json("DELETE", f"/projects/{pid}/email/{eid}")


@app.route("/api/attachment/<pid>/<aid>", methods=["DELETE"])
def delete_attachment(pid, aid):
    """Delete a single attachment without deleting its parent email."""
    return _proxy_json("DELETE", f"/projects/{pid}/attachment/{aid}")


@app.route("/api/status/<pid>")
@app.route("/api/gen_status/<pid>")   # alias for the existing frontend
def status(pid):
    return _proxy_json("GET", f"/projects/{pid}/status")


@app.route("/api/graph/<pid>")
def graph(pid):
    return _proxy_json("GET", f"/projects/{pid}/graph")


@app.route("/api/stats/<pid>")
def stats(pid):
    return _proxy_json("GET", f"/projects/{pid}/stats")


# ══════════════════════════════════════════════════════════════
#  ATTACHMENT SERVING
# ══════════════════════════════════════════════════════════════

@app.route("/api/attachment/<pid>/<eid>/<path:filename>", methods=["GET"])
def get_attachment(pid, eid, filename):
    """Fetch an attachment's bytes from the backend store."""
    url = f"{BACKEND}/projects/{pid}/email/{eid}/attachment/{filename}"
    try:
        r = http.get(url, headers=_auth_headers(), timeout=60, stream=True)
    except Exception as e:
        return jsonify({"error": f"Backend unreachable: {e}"}), 502
    return Response(
        r.iter_content(chunk_size=8192),
        status=r.status_code,
        content_type=r.headers.get("Content-Type", "application/octet-stream"),
        headers={
            "Content-Disposition": r.headers.get("Content-Disposition", ""),
        },
    )


@app.route("/api/image/<pid>/<img_id>", methods=["GET"])
def get_image(pid, img_id):
    """Fetch an inline image's PNG bytes from the backend store."""
    url = f"{BACKEND}/projects/{pid}/image/{img_id}"
    try:
        r = http.get(url, headers=_auth_headers(), timeout=30, stream=True)
    except Exception as e:
        return jsonify({"error": f"Backend unreachable: {e}"}), 502
    return Response(
        r.iter_content(chunk_size=8192),
        status=r.status_code,
        content_type=r.headers.get("Content-Type", "image/png"),
        headers={"Cache-Control": r.headers.get("Cache-Control", "private, max-age=3600")},
    )


@app.route("/api/project-doc/<pid>/<doc_id>", methods=["GET"])
def get_project_doc(pid, doc_id):
    """Fetch a project document's bytes from the backend store."""
    url = f"{BACKEND}/projects/{pid}/project-doc/{doc_id}"
    try:
        r = http.get(url, headers=_auth_headers(), timeout=60, stream=True)
    except Exception as e:
        return jsonify({"error": f"Backend unreachable: {e}"}), 502
    return Response(
        r.iter_content(chunk_size=8192),
        status=r.status_code,
        content_type=r.headers.get("Content-Type", "application/octet-stream"),
        headers={
            "Content-Disposition": r.headers.get("Content-Disposition", ""),
            "Cache-Control":       r.headers.get("Cache-Control", "private, max-age=3600"),
        },
    )


@app.route("/api/project-doc-image/<pid>/<img_id>", methods=["GET"])
def get_project_doc_image(pid, img_id):
    """
    Fetch a project-doc image's PNG bytes for inline thumbnail rendering.
    Mirrors /api/image but pulls from the project_doc_images table on
    the backend.
    """
    url = f"{BACKEND}/projects/{pid}/project-doc-image/{img_id}"
    try:
        r = http.get(url, headers=_auth_headers(), timeout=30, stream=True)
    except Exception as e:
        return jsonify({"error": f"Backend unreachable: {e}"}), 502
    return Response(
        r.iter_content(chunk_size=8192),
        status=r.status_code,
        content_type=r.headers.get("Content-Type", "image/png"),
        headers={"Cache-Control": r.headers.get("Cache-Control", "private, max-age=3600")},
    )


# NOTE: /api/agent_attachment/<eid>/<fname> was removed in v3.1.
# It used to proxy preview-image requests to a Windows agent. With
# folder ingest, all attachments live in the backend store from the
# moment they're scanned, so /api/attachment/ serves everything.
#
# NOTE: /api/refetch-attachment/<pid>/<eid> also removed.  No agent
# to re-fetch from.


# ══════════════════════════════════════════════════════════════
#  EMAIL DETAIL
# ══════════════════════════════════════════════════════════════

@app.route("/api/project-emails/<pid>", methods=["GET"])
def project_emails(pid):
    return _proxy_json("GET", f"/projects/{pid}/emails")


@app.route("/api/email/<pid>/<eid>", methods=["GET"])
def email_detail(pid, eid):
    return _proxy_json("GET", f"/projects/{pid}/email/{eid}")


@app.route("/api/email_body/<email_id>", methods=["GET"])
def email_body(email_id):
    """Deprecated alias — callers should use /api/email/<pid>/<eid>.
    Kept for backward compat with the existing frontend."""
    return _proxy_json("GET", f"/email/{email_id}/body")


# ══════════════════════════════════════════════════════════════
#  CHAT
# ══════════════════════════════════════════════════════════════

@app.route("/api/chat/<pid>", methods=["POST"])
def chat(pid):
    """Local deepseek-r1:14b takes 30-120s per answer depending on
    question complexity and retrieval depth. Give the backend a
    10-minute window before giving up — the streaming endpoint is
    a better experience but this fallback should at least complete."""
    return _proxy_json(
        "POST",
        f"/projects/{pid}/chat",
        json=request.get_json(),
        timeout=600,
    )


@app.route("/api/chat/stream/<pid>", methods=["GET"])
def chat_stream(pid):
    """SSE passthrough. Keep the connection streaming end-to-end so the
    frontend receives each chunk as it's generated, not all at the end."""
    qs  = request.query_string.decode("utf-8")
    url = f"{BACKEND}/projects/{pid}/chat/stream"
    if qs:
        url += "?" + qs
    try:
        r = http.get(url, headers=_auth_headers(), timeout=600, stream=True)
    except Exception as e:
        return jsonify({"error": f"Backend unreachable: {e}"}), 502

    def _stream():
        for line in r.iter_lines(decode_unicode=True):
            if line is not None:
                yield line + "\n"

    return Response(
        stream_with_context(_stream()),
        mimetype="text/event-stream",
        headers={
            "Cache-Control":  "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


# ══════════════════════════════════════════════════════════════
#  PST SUPPORT (kept as-is)
# ══════════════════════════════════════════════════════════════

@app.route("/api/pst/support", methods=["GET"])
def pst_support():
    return _proxy_json("GET", "/pst/support")


@app.route("/api/upload-pst/<pid>", methods=["POST"])
def upload_pst(pid):
    """Multipart passthrough — forward the uploaded PST file."""
    if "file" not in request.files:
        return jsonify({"error": "No file"}), 400
    f = request.files["file"]
    try:
        r = http.post(
            f"{BACKEND}/projects/{pid}/upload-pst",
            headers=_auth_headers(),
            files={"file": (f.filename, f.stream, f.content_type)},
            timeout=3600,     # big PSTs can take a while
        )
    except Exception as e:
        return jsonify({"error": f"Backend unreachable: {e}"}), 502
    try:
        return jsonify(r.json()), r.status_code
    except Exception:
        return Response(r.content, status=r.status_code)


@app.route("/api/pst-status/<pid>", methods=["GET"])
def pst_status(pid):
    return _proxy_json("GET", f"/projects/{pid}/pst-status")


# ══════════════════════════════════════════════════════════════
#  STARTUP
# ══════════════════════════════════════════════════════════════

if __name__ == "__main__":
    print("\n" + "="*56)
    print("  DCIL Mail KG  —  UI Server v3.1 (Folder Ingest)")
    print("="*56)
    print(f"  URL     : http://0.0.0.0:5000")
    print(f"  Backend : {BACKEND}")
    print(f"  Ingest  : POST /api/ingest-folder/<pid>")
    print("="*56 + "\n")
    app.run(host="0.0.0.0", port=5000, threaded=True)
