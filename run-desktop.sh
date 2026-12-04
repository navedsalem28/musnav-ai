#!/usr/bin/env bash
# Launch Musnav AI as a native desktop app with an embedded tabbed browser (GTK/WebKit2).
set -e
cd "$(dirname "$0")"
[ -d .venv ] || python3 -m venv --system-site-packages .venv
. .venv/bin/activate
pip install -q -r requirements.txt
exec python3 desktop_gtk.py
