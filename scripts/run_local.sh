#!/usr/bin/env bash
set -euo pipefail

# venv
source .venv/bin/activate

# load .env safely (supports quoted values)
if [ -f .env ]; then
  set -a
  . .env
  set +a
fi

# optional: if you ever want to use markets/markets.txt when HYDRO_MARKETS_CSV isn't set
if [ -z "${HYDRO_MARKETS_CSV:-}" ] && [ -f markets/markets.txt ]; then
  export HYDRO_MARKETS_CSV="$(paste -sd, markets/markets.txt)"
fi

echo "Using HYDRO_MARKET_PARAM=${HYDRO_MARKET_PARAM:-market_names}"
echo "Using HYDRO_MARKETS_CSV=${HYDRO_MARKETS_CSV:-<default>}"

python src/hydro_ingest.py
