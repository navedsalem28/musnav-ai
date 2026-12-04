"""
Musnav AI — native desktop app (pywebview + GTK/WebKit).

Runs the local FastAPI server in a background thread and shows it in a native
window. External apps (WhatsApp, WeChat, Gmail, Google, social) open in real
in-app browser windows — cookies/logins persist locally in ~/.musnav_ai.

Launch:  ./run-desktop.sh
"""
from __future__ import annotations
import os, socket, time, threading

import uvicorn
import webview

from server import app, SECRET  # reuse the same FastAPI app + per-launch secret


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


class Api:
    """Exposed to the page as window.pywebview.api"""
    def open_web(self, url: str, title: str = "Web"):
        try:
            if not (url.startswith("http://") or url.startswith("https://")):
                url = "https://" + url
            webview.create_window(title, url, width=1100, height=780, min_size=(600, 500))
            return {"ok": True}
        except Exception as e:
            return {"ok": False, "error": str(e)}

    def google(self, query: str):
        from urllib.parse import quote
        return self.open_web(f"https://www.google.com/search?q={quote(query)}", "Google")


def _serve(port: int):
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning")


def main():
    port = int(os.environ.get("COCKPIT_PORT") or _free_port())
    threading.Thread(target=_serve, args=(port,), daemon=True).start()
    # wait for the server to accept connections
    for _ in range(80):
        try:
            socket.create_connection(("127.0.0.1", port), 0.3).close()
            break
        except OSError:
            time.sleep(0.1)

    url = f"http://127.0.0.1:{port}/?k={SECRET}"
    webview.create_window("Musnav AI", url, js_api=Api(),
                          width=1420, height=900, min_size=(960, 640))
    storage = os.path.expanduser("~/.musnav_ai")
    os.makedirs(storage, exist_ok=True)
    # private_mode=False + storage_path → logins (WhatsApp, Gmail…) persist
    webview.start(storage_path=storage, private_mode=False)


if __name__ == "__main__":
    print("\n  Musnav AI — native desktop\n  (local server + in-app browser; nothing leaves your machine)\n")
    main()
