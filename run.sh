#!/usr/bin/env bash
# Start the Claude Cockpit locally. Reuses your logged-in `claude` CLI auth.
set -e
cd "$(dirname "$0")"
[ -d .venv ] || python3 -m venv .venv
. .venv/bin/activate
pip install -q -r requirements.txt
exec python3 server.py
