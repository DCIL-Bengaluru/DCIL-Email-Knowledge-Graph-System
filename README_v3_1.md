# DCIL Mail KG — v3.1 Folder Ingest

## What changed from v3.0

The Windows-agent / push-to-backend model is replaced with a simple
filesystem-based ingest. Users export their Outlook emails as OXPS/XPS
files (one per date folder, with attachments as sibling files on disk),
mount the share, and the backend scans it.

### Removed (no longer used)

- `windows_agent/` — archived, not run
- `/api/ingest` (push model) → replaced by `/api/ingest-folder/<pid>`
- `/api/agent_attachment/*` → all attachments now live in backend from
  the moment they're ingested
- `/api/refetch-attachment/*` → no agent to re-fetch from
- `/api/auth/agent-url` → no per-user agent to configure
- `pending_pushes` queue worker and all retry logic
- Agent health-check cache

The `pending_pushes` table definition stays in the schema for backward
compatibility with existing databases. The table is never written or
read by v3.1 code.

### New

- `folder_ingest.py` — OXPS parser + folder scanner
- `POST /projects/<pid>/ingest-from-folder` — scan + store
- `POST /projects/<pid>/preview-folder` — dry-run scan (no storage)
- `/api/ingest-folder/<pid>` (Flask) and `/api/preview-folder/<pid>`

## Expected folder layout

```
<root>/
    05Mar2026/
        Email_05Mar2026.oxps       ← the email
        2026_03_04-DCIL_INES_Format_Specification.pdf
    06Mar2026/
        Email_06Mar2026.oxps
        2026_03_06_INES_Project Understanding Document.pdf
    ...
```

Rules:
- Each date-named folder = one email + its attachments
- The email file is identified by the `Email_` prefix + `.oxps` extension
- Every other file in the folder is treated as an attachment
- Folders without an `Email_*.oxps` are silently skipped

## Quick-start

1. **Mount the SMB share** on the Ubuntu backend host. The default
   gvfs path works directly:
   ```
   /run/user/1000/gvfs/smb-share:server=10.15.1.24,share=video2/.../Email_Records
   ```

2. **Restart the backend** (picks up the new code):
   ```bash
   python main.py
   python app.py
   ```
   You should see the banner:
   ```
   DCIL Mail KG  —  Backend v3.1 (Folder Ingest)
   Ingest          : POST /projects/<id>/ingest-from-folder
   ```

3. **Create a project and ingest a folder** — using curl for now, since
   the frontend UI for this is on hold:

   ```bash
   TOKEN=$(curl -s -X POST http://localhost:8000/auth/login \
       -H "Content-Type: application/json" \
       -d '{"username":"admin","password":"..."}' | jq -r .token)

   PID=$(curl -s -X POST http://localhost:8000/projects \
       -H "Authorization: Bearer $TOKEN" \
       -H "Content-Type: application/json" \
       -d '{"name":"INES Test"}' | jq -r .id)

   # Preview first
   curl -s -X POST http://localhost:8000/projects/$PID/preview-folder \
       -H "Authorization: Bearer $TOKEN" \
       -H "Content-Type: application/json" \
       -d '{"root_path":"/run/user/1000/gvfs/smb-share:server=10.15.1.24,share=video2/Software department data/Nitesh/Mail Orgainizer/PDF/Email_Records"}'

   # Then ingest for real
   curl -s -X POST http://localhost:8000/projects/$PID/ingest-from-folder \
       -H "Authorization: Bearer $TOKEN" \
       -H "Content-Type: application/json" \
       -d '{"root_path":"/run/user/1000/gvfs/smb-share:server=10.15.1.24,share=video2/Software department data/Nitesh/Mail Orgainizer/PDF/Email_Records"}'

   # Kick off KG generation (same as before)
   curl -s -X POST http://localhost:8000/projects/$PID/generate \
       -H "Authorization: Bearer $TOKEN"
   ```

4. **Watch status** — `GET /projects/<pid>/status` polls until `"done"`,
   same as v3.0.

5. **Chat with the KG** — `POST /projects/<pid>/chat` or the SSE stream,
   unchanged from v3.0.

## Idempotent ingest

Email IDs are deterministic UUIDv5 hashes of
`folder_name + subject + sent_time`. Re-running `ingest-from-folder`
on the same root will skip already-ingested emails rather than
duplicating them (`skipped_duplicates` counter in the response).

This means the frontend can call ingest every time the page loads
without worrying about creating duplicates, and incremental pulls
(user adds a new dated folder to the share) just work.

## Testing the OXPS parser standalone

```bash
python folder_ingest.py /path/to/Email_Records
```

Prints a summary of every folder found, including headers, body size,
and attachment list.

## Performance notes

- OXPS parsing is pure XML processing — no OCR, no rendering. A few ms
  per email even for the 9K-char bodies in your samples.
- Attachment loading reads bytes + SHA-256 hashes them. ~1-2 GB/s on
  local disk, ~10-50 MB/s over SMB depending on link.
- For 200 emails with an average of 2 attachments each (~300 MB total),
  expect the scan to finish in 10-30 seconds over SMB. Well under the
  600s Flask-level timeout.

## Multi-user

Folder ingest is per-project, and projects are per-user, so the
multi-user story is unchanged. Each user creates a project and points
it at a folder root they have access to (probably their own subfolder
on the share).
