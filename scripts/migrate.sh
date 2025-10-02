#!/usr/bin/env bash
set -euo pipefail

# auto-load .env if present
if [ -f .env ]; then
  set -a
  . .env
  set +a
fi

: "${DATABASE_URL:?DATABASE_URL not set}"
psql "$DATABASE_URL" -f sql/hydromancer_perp.sql
echo "✅ migrations applied"
