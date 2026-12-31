#!/usr/bin/env bash
# Every unit / logic check, no cluster needed: scripts/test_*.py plus the self-checks in metrics.py and l2.py.
# Run by `npm test` and both GitHub workflows. A new test_*.py file is picked up on its own.
set -euo pipefail
cd "$(dirname "$0")/scripts"
PY=${PYTHON:-$( [ -x .venv/bin/python ] && echo .venv/bin/python || echo python3 )}
for t in test_*.py metrics.py l2.py; do "$PY" "$t"; done
