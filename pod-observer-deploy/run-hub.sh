#!/usr/bin/env bash
# One dashboard for every cluster: ./run-hub.sh, then open http://localhost:8070/
#
# Lists clusters in hub-clusters.json (copy hub-clusters.example.json). Each cluster needs
# Pod Observer installed (helm). The hub reaches it with kubectl port-forward using that
# cluster's kubeconfig, or a plain "url". No login yet: it listens on 127.0.0.1 only.
set -euo pipefail
cd "$(dirname "$0")"
CONFIG=${HUB_CONFIG:-$PWD/hub-clusters.json}
[ -f "$CONFIG" ] || { echo "No $CONFIG: cp hub-clusters.example.json hub-clusters.json and edit it." >&2; exit 1; }
cd scripts
[ -x .venv/bin/python ] || { if command -v uv >/dev/null; then uv venv -q -p 3.12 .venv; else python3 -m venv .venv; fi; }
# Reinstall when either file changed since the last start (requirements-hub.txt includes requirements.txt).
cat requirements.txt requirements-hub.txt | cmp -s - .venv/requirements-hub.txt || {
  if command -v uv >/dev/null; then uv pip install -q -p .venv -r requirements-hub.txt; else .venv/bin/pip install -q -r requirements-hub.txt; fi
  cat requirements.txt requirements-hub.txt > .venv/requirements-hub.txt; cp requirements.txt .venv/requirements.txt; }
HUB_CONFIG="$CONFIG" exec .venv/bin/uvicorn hub:app --host 127.0.0.1 --port "${PORT:-8070}" --workers 1
