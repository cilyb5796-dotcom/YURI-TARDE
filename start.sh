#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

PORT="${1:-${PORT:-8787}}"
export HOST="${HOST:-0.0.0.0}"

mkdir -p "./data/backups"

if command -v node >/dev/null 2>&1; then
  if [ -f "./package.json" ] && node -e "const p=require('./package.json'); process.exit(Object.keys(p.dependencies||{}).length>0?0:1)" 2>/dev/null; then
    [ -d "./node_modules" ] || npm install --no-audit --no-fund
  fi
  echo "[OK] Node.js found — starting server.js on ${HOST}:${PORT}"
  exec node "./server.js" "$PORT" "${@:2}"
elif command -v python3 >/dev/null 2>&1; then
  echo "[OK] Python 3 found — starting server.py on ${HOST}:${PORT}"
  exec python3 "./server.py" "$PORT" "${@:2}"
elif command -v python >/dev/null 2>&1; then
  echo "[OK] Python found — starting server.py on ${HOST}:${PORT}"
  exec python "./server.py" "$PORT" "${@:2}"
else
  echo "[INFO] Node.js and Python 3 not found — opening index.html directly."
  if command -v open >/dev/null 2>&1; then
    open "./index.html"
  elif command -v xdg-open >/dev/null 2>&1; then
    xdg-open "./index.html"
  else
    echo "Open ./index.html in your browser."
  fi
fi
