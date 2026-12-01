#!/usr/bin/env bash
# Generates a steady mix of jobs against the API so the Grafana dashboard has something to show.
#   ./ops/load.sh [jobs-per-batch] [seconds-between-batches]
set -euo pipefail
API=${API:-http://localhost:3000}
AUTH=()
[[ -n "${HOPPER_API_KEY:-}" ]] && AUTH=(-H "Authorization: Bearer $HOPPER_API_KEY")
N=${1:-50}
PAUSE=${2:-1}
while true; do
  jobs=""
  for ((i = 0; i < N; i++)); do
    case $((RANDOM % 4)) in
      0) j='{"name":"send-email","queue":"emails","payload":{"to":"user'$RANDOM'@example.com","subject":"hi"}}' ;;
      1) j='{"name":"sleep","payload":{"ms":'$((RANDOM % 300))'}}' ;;
      2) j='{"name":"flaky","payload":{"failRate":0.3},"maxAttempts":3}' ;;
      3) j='{"name":"noop","priority":5}' ;;
    esac
    jobs+="${jobs:+,}$j"
  done
  curl -fsS -X POST "$API/jobs/batch" "${AUTH[@]}" -H 'content-type: application/json' -d "{\"jobs\":[$jobs]}" >/dev/null
  printf '.'
  sleep "$PAUSE"
done
