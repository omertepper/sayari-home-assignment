#!/usr/bin/env bash
set -euo pipefail

# Walks the six §4.6 scenarios end-to-end against a local docker compose stack.
# Requires: bash, curl, jq, docker, column. Override API base via $API_BASE.

API_BASE="${API_BASE:-http://localhost:8080}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DOCS_DIR="$SCRIPT_DIR/documents"
START_TS=$(date +%s)

# Color codes (tput is more portable than raw ANSI). Falls back to empty if no TTY.
if [ -t 1 ] && command -v tput >/dev/null 2>&1; then
  C_HEADER=$(tput setaf 6; tput bold)   # cyan + bold
  C_DIM=$(tput dim)
  C_BOLD=$(tput bold)
  C_RESET=$(tput sgr0)
else
  C_HEADER="" C_DIM="" C_BOLD="" C_RESET=""
fi

header() { printf '\n%s== %s ==%s\n' "$C_HEADER" "$1" "$C_RESET"; }
dim()    { printf '%s%s%s\n' "$C_DIM" "$1" "$C_RESET"; }
bold()   { printf '%s%s%s\n' "$C_BOLD" "$1" "$C_RESET"; }

# Build the JSON body for POST /process from a file. jq -Rs reads raw stdin into a single string.
post_doc() {
  local doc_id="$1" file="$2"
  jq -Rs --arg id "$doc_id" '{document_id: $id, text: .}' < "$file" \
    | curl -fsS -X POST -H 'Content-Type: application/json' --data @- "$API_BASE/process"
}

# Poll GET /status until jq filter `$1` is true, or timeout `$2` seconds elapses.
# Usage: wait_for_status <doc_id> <timeout_sec> '<jq filter on status object>'
wait_for_status() {
  local doc_id="$1" timeout="$2" filter="$3"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    local resp; resp=$(curl -fsS "$API_BASE/documents/$doc_id/status" 2>/dev/null || echo '{}')
    if printf '%s' "$resp" | jq -e "$filter" >/dev/null 2>&1; then
      printf '%s' "$resp"
      return 0
    fi
    sleep 0.5
  done
  echo "wait_for_status timed out after ${timeout}s for $doc_id (last filter: $filter)" >&2
  curl -fsS "$API_BASE/documents/$doc_id/status" 2>/dev/null || true
  return 1
}

# Distinct ids per run so reruns don't collide with prior runs' run-fenced tokens.
SUFFIX="$(date +%s)-$$"
SMALL_ID="demo-small-$SUFFIX"
MEDIUM_ID="demo-medium-$SUFFIX"
LARGE_ID="demo-large-$SUFFIX"

# ---- Scenario 1: Happy path ------------------------------------------------
header "Scenario 1 — Happy path (small.txt)"
dim "POST /process for $SMALL_ID"
post_doc "$SMALL_ID" "$DOCS_DIR/small.txt" | jq .
dim "Polling /status until DONE (timeout 30s)..."
wait_for_status "$SMALL_ID" 30 '.status == "DONE"' | jq .
dim "First 5 classified tokens:"
curl -fsS "$API_BASE/documents/$SMALL_ID/tokens?limit=5" \
  | jq '.items | map({text, nlp_label, llm_classification})'
bold "Scenario 1 OK"

# ---- Scenario 2: Progress visibility ---------------------------------------
header "Scenario 2 — Progress visibility (medium.txt)"
dim "POST /process for $MEDIUM_ID"
post_doc "$MEDIUM_ID" "$DOCS_DIR/medium.txt" | jq -c .
deadline=$(( $(date +%s) + 90 ))
status=""
line=""
while [ "$(date +%s)" -lt "$deadline" ]; do
  line=$(curl -fsS "$API_BASE/documents/$MEDIUM_ID/status" 2>/dev/null \
    | jq -r '"status=\(.status // "?") classified=\(.classified_count // 0)/\(.total_tokens // "?")"')
  status="${line%% *}"; status="${status#status=}"
  # In-place update via \r; pad to 60 chars so shorter lines fully overwrite the previous.
  printf '\r  %-60s' "$line"
  if [ "$status" = "DONE" ]; then
    echo
    break
  fi
  sleep 0.5
done
[ "$status" = "DONE" ] || { echo; echo "medium.txt did not finish: $line" >&2; exit 1; }
bold "Scenario 2 OK"

# ---- Scenario 3: Stale-message kill-and-restart ----------------------------
header "Scenario 3 — Stale-message kill-and-restart (large.txt)"
dim "POST /process for $LARGE_ID (initial run)"
RUN1_RESP=$(post_doc "$LARGE_ID" "$DOCS_DIR/large.txt")
RUN1_ID=$(printf '%s' "$RUN1_RESP" | jq -r '.run_id')
echo "  run_id (initial) = $RUN1_ID"

dim "Waiting until classified_count >= 10 (extraction done, classification in progress)..."
wait_for_status "$LARGE_ID" 90 '.classified_count >= 10' >/dev/null

dim "Killing llm-service to leave classification messages in-flight..."
docker compose kill llm-service >/dev/null
sleep 2

dim "POST /process again for SAME document_id (stamps a new current_run_id)..."
RUN2_RESP=$(post_doc "$LARGE_ID" "$DOCS_DIR/large.txt")
RUN2_ID=$(printf '%s' "$RUN2_RESP" | jq -r '.run_id')
echo "  run_id (restart) = $RUN2_ID"

dim "Restarting llm-service; old run's classification messages should be dropped as stale..."
docker compose start llm-service >/dev/null
sleep 5

stale_hits=$(docker compose logs --since 60s llm-service 2>/dev/null | grep -c "stale message dropped" || true)
echo "  llm-service log shows $stale_hits 'stale message dropped' line(s) in last 60s"
if [ "${stale_hits:-0}" -lt 1 ]; then
  echo "  WARNING: expected >= 1 stale-drop hit; the kill window may have been too narrow." >&2
fi

dim "Polling /status until DONE for the new run (timeout 180s)..."
wait_for_status "$LARGE_ID" 180 '.status == "DONE"' \
  | jq '{document_id, status, total_tokens, classified_count}'
bold "Scenario 3 OK (initial run_id=$RUN1_ID, restart run_id=$RUN2_ID, stale_hits=$stale_hits)"

# ---- Scenario 4: Concurrent docs -------------------------------------------
header "Scenario 4 — Concurrent docs"
S4_SMALL="demo-s4-small-$SUFFIX"
S4_MEDIUM="demo-s4-medium-$SUFFIX"
S4_LARGE="demo-s4-large-$SUFFIX"
dim "POSTing all three documents in parallel..."
post_doc "$S4_SMALL"  "$DOCS_DIR/small.txt"  >/dev/null &
post_doc "$S4_MEDIUM" "$DOCS_DIR/medium.txt" >/dev/null &
post_doc "$S4_LARGE"  "$DOCS_DIR/large.txt"  >/dev/null &
wait
dim "Polling all three until DONE..."
wait_for_status "$S4_SMALL"  120 '.status == "DONE"' >/dev/null &
wait_for_status "$S4_MEDIUM" 180 '.status == "DONE"' >/dev/null &
wait_for_status "$S4_LARGE"  240 '.status == "DONE"' >/dev/null &
wait
dim "Final statuses (side-by-side):"
for id in "$S4_SMALL" "$S4_MEDIUM" "$S4_LARGE"; do
  curl -fsS "$API_BASE/documents/$id/status" \
    | jq -c '{document_id, status, total_tokens, classified_count, total_seconds: .durations.total_seconds}'
done
bold "Scenario 4 OK"

# ---- Scenario 5: Token query API -------------------------------------------
header "Scenario 5 — Token query API ($SMALL_ID)"
dim "GET /tokens?classification=PERSON"
curl -fsS "$API_BASE/documents/$SMALL_ID/tokens?classification=PERSON" \
  | jq '{total, items: (.items | map({text, nlp_label, llm_classification}))}'
dim "GET /tokens?classification=COMPANY"
curl -fsS "$API_BASE/documents/$SMALL_ID/tokens?classification=COMPANY" \
  | jq '{total, items: (.items | map({text, nlp_label, llm_classification}))}'
dim "GET /tokens?limit=5&offset=0 (page 1):"
curl -fsS "$API_BASE/documents/$SMALL_ID/tokens?limit=5&offset=0" \
  | jq '{total, limit, offset, texts: (.items | map(.text))}'
dim "GET /tokens?limit=5&offset=5 (page 2):"
curl -fsS "$API_BASE/documents/$SMALL_ID/tokens?limit=5&offset=5" \
  | jq '{total, limit, offset, texts: (.items | map(.text))}'
bold "Scenario 5 OK"

# ---- Scenario 6: NLP vs LLM disagreement -----------------------------------
# LLM buckets (COMPANY/PERSON/ADDRESS/DATE/OTHER) are coarser than spaCy's labels.
# A row is "disagreement" when spaCy's natural mapping is not the LLM's pick:
#   ORG → COMPANY, GPE|LOC → ADDRESS, PERSON → PERSON, DATE|TIME → DATE.
DISAGREE_FILTER='
  .items[]
  | select(.llm_classification != null and .nlp_label != null)
  | select(
      (.nlp_label == "ORG"                            and .llm_classification != "COMPANY") or
      ((.nlp_label == "GPE" or .nlp_label == "LOC")   and .llm_classification != "ADDRESS") or
      (.nlp_label == "PERSON"                         and .llm_classification != "PERSON")  or
      ((.nlp_label == "DATE" or .nlp_label == "TIME") and .llm_classification != "DATE")
    )
  | "\(.text)|\(.nlp_label)|\(.llm_classification)"
'
header "Scenario 6 — NLP vs LLM disagreement"
fetch_disagreements() {
  curl -fsS "$API_BASE/documents/$1/tokens?limit=500" | jq -r "$DISAGREE_FILTER"
}
DOC_FOR_S6="$MEDIUM_ID"
rows=$(fetch_disagreements "$DOC_FOR_S6")
if [ -z "$rows" ]; then
  dim "No disagreement in medium; falling back to large ($LARGE_ID)..."
  DOC_FOR_S6="$LARGE_ID"
  rows=$(fetch_disagreements "$DOC_FOR_S6")
fi
if [ -z "$rows" ]; then
  echo "No disagreement rows found in medium or large." >&2
  exit 1
fi
dim "Disagreement rows (text | nlp_label | llm_classification) from $DOC_FOR_S6:"
{ echo "TEXT|NLP_LABEL|LLM_CLASSIFICATION"; printf '%s\n' "$rows"; } | column -t -s'|'
n_rows=$(printf '%s\n' "$rows" | wc -l | tr -d ' ')
bold "Scenario 6 OK ($n_rows disagreement row(s))"

# ---- Footer ----------------------------------------------------------------
ELAPSED=$(( $(date +%s) - START_TS ))
header "All scenarios completed in ${ELAPSED}s"
