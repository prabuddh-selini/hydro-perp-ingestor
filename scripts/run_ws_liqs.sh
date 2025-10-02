#!/usr/bin/env bash
set -euo pipefail
# shellcheck disable=SC1091
source .venv/bin/activate

# load .env safely (supports quoted values)
if [ -f .env ]; then
  set -a
  . .env
  set +a
fi

# Run the WS ingestor
exec python -u src/ws_liquidations.py
