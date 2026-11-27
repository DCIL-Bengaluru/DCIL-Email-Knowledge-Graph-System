#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────
#  build_project.sh — DCIL Mail KG end-to-end project builder
# ─────────────────────────────────────────────────────────────────────────
#
#  Creates a new project, ingests emails from a folder OR uploads
#  standalone project documents, kicks off graph generation, and tails
#  progress until the KG is ready.
#
#  Usage:
#    # Email-based project (folder scan):
#    ./build_project.sh "INES Full"
#    ./build_project.sh "INES Full" /path/to/emails
#
#    # Document-only project (upload files directly):
#    ./build_project.sh "AR Distress" --docs /path/to/file1.xls /path/to/file2.pdf
#
#    # Mixed: emails + extra documents:
#    ./build_project.sh "Mixed Project" /path/to/emails --docs /path/to/extra.xls
#
#  Environment overrides (optional):
#    BACKEND_URL=http://localhost:8000
#    USERNAME=admin
#    PASSWORD=admin123
#
#  This script does NOT delete or modify existing projects. It only
#  creates a new one.
# ─────────────────────────────────────────────────────────────────────────

set -euo pipefail

# ── Configuration ───────────────────────────────────────────────────────
BACKEND_URL="${BACKEND_URL:-http://localhost:8000}"
USERNAME="${USERNAME:-admin}"
PASSWORD="${PASSWORD:-admin123}"
POLL_INTERVAL=10

# ── Parse arguments ─────────────────────────────────────────────────────
# Syntax:
#   build_project.sh [NAME] [SMB_PATH] [--docs FILE1 FILE2 ...]
PROJECT_NAME=""
SMB_PATH=""
DOC_FILES=()
PARSING_DOCS=false

for arg in "$@"; do
    if [[ "$arg" == "--docs" ]]; then
        PARSING_DOCS=true
        continue
    fi
    if $PARSING_DOCS; then
        DOC_FILES+=("$arg")
    elif [[ -z "$PROJECT_NAME" ]]; then
        PROJECT_NAME="$arg"
    elif [[ -z "$SMB_PATH" ]]; then
        SMB_PATH="$arg"
    fi
done

# Defaults
PROJECT_NAME="${PROJECT_NAME:-Project $(date +%Y-%m-%d-%H%M)}"

# Default SMB path only if no --docs provided and no explicit path
DEFAULT_SMB="/run/user/1000/gvfs/smb-share:server=10.15.1.24,share=video2/Software department data/Nitesh/Mail Orgainizer/PDF/Email_Records"
if [[ -z "$SMB_PATH" && ${#DOC_FILES[@]} -eq 0 ]]; then
    SMB_PATH="$DEFAULT_SMB"
fi

# Determine project mode
HAS_EMAILS=false
HAS_DOCS=false
[[ -n "$SMB_PATH" ]] && HAS_EMAILS=true
[[ ${#DOC_FILES[@]} -gt 0 ]] && HAS_DOCS=true

# ── Pretty output ───────────────────────────────────────────────────────
GREEN='\033[0;32m'; RED='\033[0;31m'; YELLOW='\033[0;33m'
BLUE='\033[0;34m';  BOLD='\033[1m';   DIM='\033[2m'; NC='\033[0m'

step()  { echo -e "\n${BOLD}${BLUE}▸ $*${NC}"; }
ok()    { echo -e "  ${GREEN}✓${NC} $*"; }
fail()  { echo -e "  ${RED}✗${NC} $*"; exit 1; }
warn()  { echo -e "  ${YELLOW}!${NC} $*"; }
info()  { echo -e "  ${DIM}$*${NC}"; }

trap 'echo -e "\n${RED}✗ Aborted${NC}"; exit 130' INT TERM

# ── Preflight ───────────────────────────────────────────────────────────
step "Preflight checks"

for cmd in curl python3; do
    command -v "$cmd" >/dev/null 2>&1 || fail "$cmd not found in PATH"
done
ok "curl and python3 available"

if ! curl -s --max-time 5 "${BACKEND_URL}/health" >/dev/null 2>&1; then
    fail "Cannot reach backend at ${BACKEND_URL}. Is main.py running?"
fi
ok "Backend reachable at ${BACKEND_URL}"

# Validate email folder if using email mode
if $HAS_EMAILS; then
    if [[ ! -d "$SMB_PATH" ]]; then
        if $HAS_DOCS; then
            warn "Email folder not accessible: $SMB_PATH — will skip email ingest"
            HAS_EMAILS=false
        else
            fail "Folder not accessible: $SMB_PATH
       Mount the SMB share or use --docs to upload files directly."
        fi
    else
        folder_count=$(find "$SMB_PATH" -mindepth 1 -maxdepth 1 -type d 2>/dev/null | wc -l)
        ok "Found $folder_count date folder(s) in email source path"
    fi
fi

# Validate document files
if $HAS_DOCS; then
    for f in "${DOC_FILES[@]}"; do
        if [[ ! -f "$f" ]]; then
            fail "Document file not found: $f"
        fi
    done
    ok "All ${#DOC_FILES[@]} document file(s) accessible"
fi

if ! $HAS_EMAILS && ! $HAS_DOCS; then
    fail "Nothing to ingest. Provide an email folder path or --docs with files."
fi

# Show mode
if $HAS_EMAILS && $HAS_DOCS; then
    info "Mode: emails + standalone documents"
elif $HAS_EMAILS; then
    info "Mode: email-based project"
else
    info "Mode: document-only project (no emails)"
fi

# ── Step 1: Log in ──────────────────────────────────────────────────────
step "Authenticating as ${USERNAME}"

LOGIN_RESPONSE=$(curl -s -X POST "${BACKEND_URL}/auth/login" \
    -H "Content-Type: application/json" \
    -d "{\"username\":\"${USERNAME}\",\"password\":\"${PASSWORD}\"}")

TOKEN=$(echo "$LOGIN_RESPONSE" \
    | python3 -c "import sys,json
try: print(json.load(sys.stdin)['token'])
except: pass" 2>/dev/null)

if [[ -z "$TOKEN" ]]; then
    fail "Login failed. Response: $LOGIN_RESPONSE"
fi
ok "Token acquired (${TOKEN:0:25}...)"

AUTH_H=(-H "Authorization: Bearer ${TOKEN}")

# ── Step 2: Create project ──────────────────────────────────────────────
step "Creating project: ${BOLD}${PROJECT_NAME}${NC}"

CREATE_RESPONSE=$(curl -s -X POST "${BACKEND_URL}/projects" \
    "${AUTH_H[@]}" \
    -H "Content-Type: application/json" \
    -d "$(python3 -c "import json,sys; print(json.dumps({'name': sys.argv[1]}))" "$PROJECT_NAME")")

PID=$(echo "$CREATE_RESPONSE" \
    | python3 -c "import sys,json
try: print(json.load(sys.stdin)['id'])
except: pass" 2>/dev/null)

if [[ -z "$PID" ]]; then
    fail "Project creation failed. Response: $CREATE_RESPONSE"
fi
ok "Project created — id: ${PID}"

# ── Step 3a: Ingest emails (if applicable) ──────────────────────────────
EMAILS_STORED=0

if $HAS_EMAILS; then
    step "Ingesting email folder (this may take 30-90 seconds for SMB scan)"

    INGEST_RESPONSE=$(curl -s -X POST "${BACKEND_URL}/projects/${PID}/ingest-from-folder" \
        "${AUTH_H[@]}" \
        -H "Content-Type: application/json" \
        -d "$(python3 -c "import json,sys; print(json.dumps({'root_path': sys.argv[1]}))" "$SMB_PATH")" \
        --max-time 300)

    PARSE=$(echo "$INGEST_RESPONSE" | python3 -c "
import sys, json
try:
    d = json.load(sys.stdin)
except Exception as e:
    print('ERROR|Could not parse response: ' + str(e))
    sys.exit(0)
if 'detail' in d or 'error' in d:
    print('ERROR|' + str(d.get('detail') or d.get('error')))
    sys.exit(0)
e_found = d.get('emails_found',0)
e_store = d.get('emails_stored',0)
a_store = d.get('attachments_stored',0)
i_store = d.get('images_stored',0)
pd_store = d.get('project_docs_stored',0)
skipped = d.get('skipped_duplicates',0)
print(f'OK|{e_found}|{e_store}|{a_store}|{i_store}|{pd_store}|{skipped}')
")
    IFS='|' read -r STATUS V1 V2 V3 V4 V5 V6 <<< "$PARSE"
    if [[ "$STATUS" != "OK" ]]; then
        if $HAS_DOCS; then
            warn "Email ingest failed: $V1 — continuing with document upload"
        else
            fail "Ingest failed: $V1"
        fi
    else
        ok "Ingest complete:"
        info "  Emails found:        $V1"
        info "  Emails stored:       $V2"
        info "  Attachments stored:  $V3"
        info "  Images stored:       $V4"
        info "  Project docs stored: $V5"
        info "  Skipped (duplicates):$V6"
        EMAILS_STORED="$V2"
    fi
fi

# ── Step 3b: Upload standalone documents (if --docs provided) ───────────
DOCS_UPLOADED=0

if $HAS_DOCS; then
    step "Uploading ${#DOC_FILES[@]} standalone document(s)"

    for f in "${DOC_FILES[@]}"; do
        fname=$(basename "$f")
        info "Uploading: $fname"

        UPLOAD_RESPONSE=$(curl -s -X POST "${BACKEND_URL}/projects/${PID}/upload-project-doc" \
            "${AUTH_H[@]}" \
            -F "file=@${f}" \
            --max-time 120)

        UP_STATUS=$(echo "$UPLOAD_RESPONSE" | python3 -c "
import sys, json
try:
    d = json.load(sys.stdin)
    s = d.get('status','unknown')
    m = d.get('message','')
    print(s + '|' + m)
except Exception as e:
    print('error|' + str(e))
" 2>/dev/null)
        IFS='|' read -r USTATUS UMSG <<< "$UP_STATUS"

        case "$USTATUS" in
            stored)
                ok "$fname — uploaded successfully"
                DOCS_UPLOADED=$((DOCS_UPLOADED + 1))
                ;;
            already_exists)
                warn "$fname — already exists in project (skipped)"
                ;;
            *)
                warn "$fname — upload issue: $UMSG"
                ;;
        esac
    done

    ok "Documents uploaded: $DOCS_UPLOADED / ${#DOC_FILES[@]}"
fi

# ── Check we have something to generate ─────────────────────────────────
if [[ "$EMAILS_STORED" -eq 0 && "$DOCS_UPLOADED" -eq 0 ]]; then
    # Check if emails were skipped as duplicates or docs already existed
    if $HAS_EMAILS && [[ "${V6:-0}" -gt 0 ]]; then
        ok "All emails were duplicates — project may already have data"
    elif $HAS_DOCS; then
        ok "Documents may already exist — proceeding with generation"
    else
        fail "No emails or documents were stored. Cannot generate KG."
    fi
fi

# ── Step 4: Start KG generation ─────────────────────────────────────────
step "Starting KG generation"

if $HAS_EMAILS && [[ "$EMAILS_STORED" -gt 0 ]]; then
    info "Phases: emails → attachments → project docs → images"
else
    info "Phases: project docs (document-only mode)"
fi

GEN_RESPONSE=$(curl -s -X POST "${BACKEND_URL}/projects/${PID}/generate" \
    "${AUTH_H[@]}")
echo "$GEN_RESPONSE" | grep -q "started" \
    && ok "Generation worker started" \
    || warn "Unexpected generate response: $GEN_RESPONSE"

# ── Step 5: Poll until done ─────────────────────────────────────────────
step "Tracking progress (Ctrl+C to detach — generation continues in background)"

START_TS=$(date +%s)
LAST_STATUS=""

while true; do
    STATUS_JSON=$(curl -s "${BACKEND_URL}/projects/${PID}/status" "${AUTH_H[@]}" --max-time 10 || echo '{}')

    PARSED=$(echo "$STATUS_JSON" | python3 -c "
import sys, json
try:
    d = json.load(sys.stdin)
    s = d.get('gen_status') or d.get('status') or 'unknown'
    e = d.get('gen_error') or ''
    print(s + '|' + e)
except:
    print('parse_error|')
")
    CURRENT_STATUS="${PARSED%%|*}"
    ERR_MSG="${PARSED#*|}"

    NOW=$(date +%s)
    ELAPSED=$((NOW - START_TS))
    M=$((ELAPSED / 60)); S=$((ELAPSED % 60))

    if [[ "$CURRENT_STATUS" != "$LAST_STATUS" ]]; then
        printf "\r  ${DIM}[%02d:%02d]${NC} status: ${BOLD}%-40s${NC}\n" "$M" "$S" "$CURRENT_STATUS"
        LAST_STATUS="$CURRENT_STATUS"
    else
        printf "\r  ${DIM}[%02d:%02d]${NC} status: ${BOLD}%-40s${NC}" "$M" "$S" "$CURRENT_STATUS"
    fi

    case "$CURRENT_STATUS" in
        done)
            echo ""
            ok "Generation complete in ${M}m${S}s"
            break
            ;;
        error)
            echo ""
            fail "Generation errored: $ERR_MSG"
            ;;
        cancelled)
            echo ""
            fail "Generation was cancelled"
            ;;
    esac

    sleep "$POLL_INTERVAL"
done

# ── Step 6: Final summary ──────────────────────────────────────────────
step "Final summary"

STATS=$(curl -s "${BACKEND_URL}/projects/${PID}/stats" "${AUTH_H[@]}" 2>/dev/null || echo '{}')
echo "$STATS" | python3 -m json.tool 2>/dev/null \
    | sed 's/^/    /' \
    || info "(stats endpoint unavailable — project is still ready to chat)"

echo ""
echo -e "${GREEN}${BOLD}═══════════════════════════════════════════════════════════════════${NC}"
echo -e "  ${GREEN}${BOLD}✓ Project ready${NC}"
echo -e "  Project name : ${PROJECT_NAME}"
echo -e "  Project id   : ${PID}"
if $HAS_EMAILS; then
    echo -e "  Emails stored: ${EMAILS_STORED}"
fi
if $HAS_DOCS; then
    echo -e "  Docs uploaded: ${DOCS_UPLOADED}"
fi
echo -e "  Open in chat : ${BLUE}http://$(hostname -I | awk '{print $1}'):5000/chat${NC}"
echo -e "${GREEN}${BOLD}═══════════════════════════════════════════════════════════════════${NC}"