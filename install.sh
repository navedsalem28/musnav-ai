#!/usr/bin/env bash
# Install Musnav AI as a desktop app: generates the icon + a .desktop entry so it
# shows in the app grid and can be pinned to the dash (proper icon, click to launch).
set -e
cd "$(dirname "$0")"
DIR="$(pwd)"
[ -d .venv ] || python3 -m venv --system-site-packages .venv
. .venv/bin/activate
pip install -q -r requirements.txt
# generate the icon
ICON="$(python3 -c 'import desktop_gtk; print(desktop_gtk.make_icon())')"
APPS="$HOME/.local/share/applications"
mkdir -p "$APPS"
cat > "$APPS/musnav-ai.desktop" <<DESK
[Desktop Entry]
Type=Application
Name=Musnav AI
Comment=Your local AI cockpit — China to the world
Exec=$DIR/run-desktop.sh
Icon=$ICON
Terminal=false
Categories=Development;Utility;Network;
StartupWMClass=ai.musnav.cockpit
StartupNotify=true
DESK
chmod +x "$APPS/musnav-ai.desktop"
update-desktop-database "$APPS" 2>/dev/null || true
echo "Installed: $APPS/musnav-ai.desktop"
echo "Icon:      $ICON"
echo
echo "Now open your apps grid, find 'Musnav AI', right-click → Pin to Dash."
