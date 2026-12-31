#!/usr/bin/env bash
# Dashboard tests in a real browser, against Pod Observer running on a FAKE cluster
# (bin/kubectl). No Kubernetes needed. Checks routing, the fix / approve flows,
# modals, keyboard + focus handling, and axe-core accessibility in light, dark and at 320 px.
#
#   cd e2e/ui && npm ci && npx playwright install chromium && ./run.sh
#   (or CHROME_PATH=/path/to/chrome ./run.sh to use an installed Chrome)
set -euo pipefail
cd "$(dirname "$0")"
ROOT=$(cd ../.. && pwd)
PORT=${PORT:-8090}
PY=${PYTHON:-$( [ -x "$ROOT/scripts/.venv/bin/python" ] && echo "$ROOT/scripts/.venv/bin/python" || echo python3 )}

export FAKE_KUBECTL_STATE=$(mktemp)            # fresh copy of the seeded state every run
cp seed-state.json "$FAKE_KUBECTL_STATE"
LOG=$(mktemp)
(cd "$ROOT/scripts" && PATH="$PWD/../e2e/ui/bin:$PATH" WATCHER_ENABLED=false REMEDIATION_MODE=shadow \
  POD_NAMESPACE=pod-observer exec "$PY" -m uvicorn api:app --host 127.0.0.1 --port "$PORT") >"$LOG" 2>&1 &
SERVER=$!
trap 'kill $SERVER 2>/dev/null; rm -f "$FAKE_KUBECTL_STATE"' EXIT
for _ in $(seq 40); do curl -sf "http://127.0.0.1:$PORT/health" >/dev/null && break; sleep 0.5; done
curl -sf "http://127.0.0.1:$PORT/health" >/dev/null || { echo "server didn't start:"; cat "$LOG"; exit 1; }

export BASE_URL="http://localhost:$PORT"
fail=0
for suite in dashboard phone barepod askclaude wrongpod settings; do
  echo "== $suite"
  node "$suite.mjs" > "$LOG.$suite" 2>&1 || fail=1
  grep -v '^PASS' "$LOG.$suite" || true          # failures, axe details and the summary line
done
exit $fail
