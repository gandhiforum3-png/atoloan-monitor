#!/usr/bin/env bash
# Run Pod Observer on this machine against your current kube context (no image, no Helm).
#
#   kind create cluster --name pod-observer   # if you have no cluster yet
#   ./run-local.sh                            # then open http://localhost:8080/
#
# Uses ~/.kube/config (watcher falls back to it outside a cluster). State isn't persisted
# (POD_NAMESPACE unset) and fixes run in shadow mode unless you export REMEDIATION_MODE=enforce.
# ANTHROPIC_API_KEY is optional: without it only the L1 runbook runs.
set -euo pipefail
cd "$(dirname "$0")/scripts"

kubectl config current-context >/dev/null || { echo "No kube context: create a cluster first (see top of this file)." >&2; exit 1; }
echo "Using kube context: $(kubectl config current-context)"

[ -x .venv/bin/python ] || { if command -v uv >/dev/null; then uv venv -q -p 3.12 .venv; else python3 -m venv .venv; fi; }
# Reinstall when requirements.txt changed since the last start, or security updates never reach this machine.
cmp -s requirements.txt .venv/requirements.txt || {
  if command -v uv >/dev/null; then uv pip install -q -p .venv -r requirements.txt; else .venv/bin/pip install -q -r requirements.txt; fi
  cp requirements.txt .venv/requirements.txt; }

exec .venv/bin/uvicorn api:app --host 127.0.0.1 --port "${PORT:-8080}" --workers 1
