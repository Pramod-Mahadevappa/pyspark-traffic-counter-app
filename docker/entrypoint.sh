#!/usr/bin/env bash
set -e
if [ "$1" = "bash" ]; then
  exec /bin/bash
fi
ruff check . --exit-zero
pytest -v --maxfail=1 --disable-warnings tests/
python /app/app/main.py
