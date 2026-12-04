"""
Musnav AI — native desktop app (GTK + WebKit2).

The PRODUCT is the Musnav cockpit (full window: its own sidebar + content). Web
apps (WhatsApp, WeChat, Gmail, Web Search) are sidebar items *inside* the product:
clicking one shows its web view in the content area (the cockpit sidebar stays
visible), exactly like switching to a project. Web Search is a mini tabbed browser.
Logins/cookies persist locally; proper app id + icon so it pins to the dash.
"""
from __future__ import annotations
import os, socket, time, threading, json, math

import gi
gi.require_version("Gtk", "3.0")
gi.require_version("WebKit2", "4.1")
from gi.repository import Gtk, WebKit2, GLib, Gdk, GdkPixbuf, Gio
import cairo
import uvicorn
from server import app as fastapi_app, SECRET

APP_ID = "ai.musnav.cockpit"
STORAGE = os.path.expanduser("~/.musnav_ai")
SIDEBAR_W = 240   # must match the cockpit CSS `aside{width:240px}`
HEADER_H = 54     # must match the cockpit `.top` bar height (padding 13 + content + border)
os.makedirs(STORAGE, exist_ok=True)


def _free_port() -> int:
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p


def make_icon() -> str:
    path = os.path.join(STORAGE, "icon.png"); W = 256
    surf = cairo.ImageSurface(cairo.FORMAT_ARGB32, W, W); cr = cairo.Context(surf)
    x, y, w, h, rad = 16, 16, W - 32, W - 32, 58
    cr.new_sub_path()
    cr.arc(x + w - rad, y + rad, rad, -math.pi / 2, 0)
    cr.arc(x + w - rad, y + h - rad, rad, 0, math.pi / 2)
    cr.arc(x + rad, y + h - rad, rad, math.pi / 2, math.pi)
    cr.arc(x + rad, y + rad, rad, math.pi, 1.5 * math.pi); cr.close_path()
    g = cairo.LinearGradient(0, 0, W, W)
    g.add_color_stop_rgb(0, 0.48, 0.63, 1.0); g.add_color_stop_rgb(1, 0.12, 0.23, 0.48)
    cr.set_source(g); cr.fill()
    cr.set_source_rgb(1, 1, 1); cr.set_line_width(22)
    cr.set_line_join(cairo.LINE_JOIN_ROUND); cr.set_line_cap(cairo.LINE_CAP_ROUND)
    cr.move_to(70, 188); cr.line_to(70, 76); cr.line_to(128, 148); cr.line_to(186, 76); cr.line_to(186, 188); cr.stroke()
    cr.arc(128, 148, 12, 0, 2 * math.pi); cr.fill()
    surf.write_to_png(path); return path


def _norm(u: str) -> str:
    u = (u or "").strip()
    if not u:
        return "https://www.google.com/"
    if " " in u or "." not in u:
        from urllib.parse import quote
        return "https://www.google.com/search?q=" + quote(u)
    return u if u.startswith(("http://", "https://")) else "https://" + u


class Musnav:
    def __init__(self, app: Gtk.Application, port: int):
        self.base = f"http://127.0.0.1:{port}/?k={SECRET}"
        icon = make_icon()
        dm = WebKit2.WebsiteDataManager(base_data_directory=STORAGE,
                                        base_cache_directory=os.path.join(STORAGE, "cache"))
        self.ctx = WebKit2.WebContext.new_with_website_data_manager(dm)
        self.ctx.set_favicon_database_directory(os.path.join(STORAGE, "favicons"))
        cm = self.ctx.get_cookie_manager()
        cm.set_persistent_storage(os.path.join(STORAGE, "cookies.sqlite"), WebKit2.CookiePersistentStorage.SQLITE)
        cm.set_accept_policy(WebKit2.CookieAcceptPolicy.ALWAYS)

        self.win = Gtk.ApplicationWindow(application=app)
        self.win.set_title("Musnav AI"); self.win.set_default_size(1440, 900)
        try: self.win.set_icon_from_file(icon)
        except Exception: pass

        # cockpit fills the window; web views overlay the content region (right of the sidebar)
        self.overlay = Gtk.Overlay()
        ucm = WebKit2.UserContentManager()
        ucm.register_script_message_handler("musnav")
        ucm.connect("script-message-received::musnav", self._on_js)
        self.cockpit = WebKit2.WebView(web_context=self.ctx, user_content_manager=ucm)
        self._allow_autoplay(self.cockpit)
        self.cockpit.load_uri(self.base)
        self.overlay.add(self.cockpit)

        self.webpane = Gtk.Box()
        self.webpane.set_name("musnavweb")
        self.webstack = Gtk.Stack()
        self.webpane.pack_start(self.webstack, True, True, 0)
        self.overlay.add_overlay(self.webpane)
        self.overlay.set_overlay_pass_through(self.webpane, False)
        # opaque background for the web pane chrome (toolbars/tabs) so the cockpit
        # header never bleeds through behind an open web app
        css = Gtk.CssProvider()
        css.load_from_data(b"#musnavweb, #musnavweb box, #musnavweb notebook, "
                           b"#musnavweb notebook header, #musnavweb notebook tab "
                           b"{ background-color: @theme_base_color; }")
        Gtk.StyleContext.add_provider_for_screen(
            Gdk.Screen.get_default(), css, Gtk.STYLE_PROVIDER_PRIORITY_APPLICATION)
        self._sidebar_w = SIDEBAR_W
        self.overlay.connect("get-child-position", self._pos)   # keep web views right of the sidebar
        self.win.add(self.overlay)
        self.win.show_all()       # show everything (incl. webstack) so later .show() reveals content
        self.webpane.hide()       # then hide just the web pane
        self.apps: dict[str, Gtk.Widget] = {}
        self._dark = False

    def _pos(self, overlay, widget, alloc):
        if widget is self.webpane:
            a = overlay.get_allocation()
            w = self._sidebar_w
            # start the web pane BELOW the cockpit top bar so the social icons,
            # notification bell, connectivity & theme stay reachable over any web app
            alloc.x, alloc.y = w, HEADER_H
            alloc.width = max(0, a.width - w)
            alloc.height = max(0, a.height - HEADER_H)
            return True
        return False

    # ---- bridge from the cockpit page ----
    def _on_js(self, _ucm, js_result):
        import sys
        try:
            d = json.loads(js_result.get_js_value().to_string())
        except Exception as e:
            print("[musnav] bad bridge msg:", e, file=sys.stderr, flush=True); return
        print("[musnav] bridge:", d, file=sys.stderr, flush=True)
        act = d.get("action")
        if act == "showapp":
            GLib.idle_add(self.show_app, d.get("key"), d.get("url"), d.get("title", "Web"), bool(d.get("tabbed")))
        elif act == "hideweb":
            GLib.idle_add(self.webpane.hide)
        elif act == "addproject":
            GLib.idle_add(self._add_project_dialog)
        elif act == "login":
            GLib.idle_add(self._open_login_terminal)
        elif act == "theme":
            GLib.idle_add(self._set_dark, bool(d.get("dark")))
        elif act == "sidebar":
            try: w = int(d.get("w") or SIDEBAR_W)
            except Exception: w = SIDEBAR_W
            GLib.idle_add(self._set_sidebar, max(56, min(400, w)))

    def _inject(self, js):
        try: self.cockpit.evaluate_javascript(js, -1, None, None, None, None, None)
        except Exception:
            try: self.cockpit.run_javascript(js, None, None, None)
            except Exception: pass

    # open a terminal running `claude login` so the user can sign in; the cockpit's
    # "Re-check" button then re-queries /api/account
    def _open_login_terminal(self):
        import shutil, subprocess, sys
        cmd = 'claude login; echo; echo "You can close this window and press Re-check in Musnav."; exec bash'
        for term, args in (("gnome-terminal", ["--", "bash", "-lc", cmd]),
                           ("konsole", ["-e", "bash", "-lc", cmd]),
                           ("xfce4-terminal", ["-e", f"bash -lc '{cmd}'"]),
                           ("x-terminal-emulator", ["-e", "bash", "-lc", cmd]),
                           ("xterm", ["-e", "bash", "-lc", cmd])):
            if shutil.which(term):
                try:
                    subprocess.Popen([term, *args])
                    return
                except Exception as e:
                    print("[musnav] login term failed:", term, e, file=sys.stderr, flush=True)
        print("[musnav] no terminal emulator found for claude login", file=sys.stderr, flush=True)

    def _ensure_add_css(self):
        if getattr(self, "_add_css", None):
            return
        css = Gtk.CssProvider()
        css.load_from_data(b"""
        .musnav-add.light { background:#ffffff; }
        .musnav-add.dark  { background:#17171c; }
        .musnav-add .np-title { font-weight:800; font-size:15pt; }
        .musnav-add.light .np-title { color:#15151b; } .musnav-add.dark .np-title { color:#ededf0; }
        .musnav-add .np-sub { font-size:9.5pt; } .musnav-add.light .np-sub { color:#6b6b75; } .musnav-add.dark .np-sub { color:#9b9ba6; }
        .musnav-add entry { border-radius:11px; padding:9px 12px; }
        .musnav-add.light entry { background:#f5f5f7; color:#15151b; border:1px solid #e3e3ea; }
        .musnav-add.dark  entry { background:#131317; color:#ededf0; border:1px solid #26262f; }
        .musnav-add entry:focus { border-color:#6e8bf2; box-shadow:none; }
        .musnav-add button { border-radius:10px; padding:7px 17px; font-weight:600; }
        .musnav-add.light button { background:#f0f0f3; color:#33333b; border:1px solid #e3e3ea; }
        .musnav-add.dark  button { background:#20202a; color:#d4d4dd; border:1px solid #2c2c38; }
        .musnav-add button.suggested-action { background:#6e8bf2; color:#ffffff; border:none; }
        .musnav-add button.suggested-action:hover { background:#5c7bec; }
        """)
        Gtk.StyleContext.add_provider_for_screen(
            Gdk.Screen.get_default(), css, Gtk.STYLE_PROVIDER_PRIORITY_APPLICATION + 1)
        self._add_css = css

    # native Add-project dialog — floats ABOVE the web-app layer so the open web app
    # (WhatsApp/Gmail/…) stays visible behind it instead of being hidden; styled to
    # match the in-app HTML "Add project" card so both entry points look identical.
    def _add_project_dialog(self):
        self._ensure_add_css()
        dlg = Gtk.Dialog(transient_for=self.win, modal=True, use_header_bar=False)
        dlg.set_title("Add project"); dlg.set_default_size(380, -1)
        sc = dlg.get_style_context(); sc.add_class("musnav-add"); sc.add_class("dark" if self._dark else "light")
        dlg.add_button("Cancel", Gtk.ResponseType.CANCEL)
        add = dlg.add_button("Add", Gtk.ResponseType.OK)
        try: add.get_style_context().add_class("suggested-action")
        except Exception: pass
        box = dlg.get_content_area(); box.set_spacing(9)
        try: box.set_border_width(18)
        except Exception: pass
        title = Gtk.Label(label="Add project", xalign=0); title.get_style_context().add_class("np-title")
        sub = Gtk.Label(label="Give it a name — the folder & work type are optional.", xalign=0)
        sub.get_style_context().add_class("np-sub"); sub.set_line_wrap(True)
        box.add(title); box.add(sub)
        e_name = Gtk.Entry(); e_name.set_placeholder_text("Name (e.g. my-project)"); e_name.set_activates_default(True)
        e_path = Gtk.Entry(); e_path.set_placeholder_text("Folder path (optional — defaults to home)")
        e_type = Gtk.Entry(); e_type.set_placeholder_text("Work type (e.g. Code, Scholarship)")
        prow = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=6)
        browse = Gtk.Button(label="Browse…")
        def on_browse(_b):
            fc = Gtk.FileChooserDialog(title="Pick a folder", transient_for=dlg,
                                       action=Gtk.FileChooserAction.SELECT_FOLDER)
            fc.add_button("Cancel", Gtk.ResponseType.CANCEL); fc.add_button("Select", Gtk.ResponseType.OK)
            if fc.run() == Gtk.ResponseType.OK:
                e_path.set_text(fc.get_filename() or "")
            fc.destroy()
        browse.connect("clicked", on_browse)
        prow.pack_start(e_path, True, True, 0); prow.pack_start(browse, False, False, 0)
        box.add(e_name); box.add(prow); box.add(e_type)
        try: dlg.set_default_response(Gtk.ResponseType.OK)
        except Exception: pass
        dlg.show_all(); e_name.grab_focus()
        resp = dlg.run()
        if resp == Gtk.ResponseType.OK and e_name.get_text().strip():
            payload = json.dumps({"name": e_name.get_text().strip(),
                                  "path": e_path.get_text().strip(),
                                  "type": e_type.get_text().strip()})
            self._inject("window.__nativeAddProject && window.__nativeAddProject(%s);" % json.dumps(payload))
        dlg.destroy()

    def _set_sidebar(self, w):
        self._sidebar_w = w
        try: self.overlay.queue_resize()      # reposition the web pane right of the (new) sidebar
        except Exception: pass

    def _set_dark(self, dark):
        self._dark = bool(dark)
        try:
            Gtk.Settings.get_default().set_property("gtk-application-prefer-dark-theme", self._dark)
        except Exception:
            pass
        vs = []
        self._collect_webviews(self.webstack, vs)
        for v in vs:
            self._apply_scheme(v)
            try: v.reload()           # re-render with the new prefers-color-scheme
            except Exception: pass

    def _collect_webviews(self, w, out):
        if isinstance(w, WebKit2.WebView):
            out.append(w)
        elif isinstance(w, Gtk.Container):
            for c in w.get_children():
                self._collect_webviews(c, out)

    # force the CSS `color-scheme` so compliant sites + default page chrome follow Musnav's theme
    def _apply_scheme(self, view):
        scheme = "dark" if self._dark else "light"
        js = ("(function(){var s=%r;document.documentElement.style.colorScheme=s;"
              "var m=document.querySelector('meta[name=color-scheme]')||document.createElement('meta');"
              "m.name='color-scheme';m.content=s;if(!m.parentNode)document.head.appendChild(m);})();" % scheme)
        try:
            view.evaluate_javascript(js, -1, None, None, None, None, None)
        except Exception:
            try: view.run_javascript(js, None, None, None)
            except Exception: pass

    def _wire_scheme(self, view):
        # (re)apply on every finished load so SPA navigations keep the theme
        def _on_load(v, ev):
            if ev == WebKit2.LoadEvent.FINISHED:
                self._apply_scheme(v)
        view.connect("load-changed", _on_load)

    def show_app(self, key, url, title, tabbed=False):
        import sys
        key = (key or title or url).strip().lower()
        print("[musnav] show_app:", key, url, file=sys.stderr, flush=True)
        if key not in self.apps:
            page = self._browser(url, title) if tabbed else self._single(url, title)
            self.webstack.add_named(page, key); self.apps[key] = page
        self.apps[key].show_all()
        self.webstack.set_visible_child(self.apps[key])
        try: self.overlay.reorder_overlay(self.webpane, -1)
        except Exception: pass
        self.webpane.show_all()

    # single-site view (WhatsApp / Gmail / WeChat) — clean, no browser chrome (built-in feel)
    def _allow_autoplay(self, view):
        # let the cockpit play TTS/audio without a fresh user gesture each time
        try:
            s = view.get_settings()
            s.set_property("media-playback-requires-user-gesture", False)
        except Exception:
            pass

    def _single(self, url, title):
        view = WebKit2.WebView(web_context=self.ctx)
        self._allow_autoplay(view)
        self._wire_scheme(view)
        view.load_uri(_norm(url))
        return view

    # Web Search — a mini tabbed browser (multiple tabs inside one project item)
    def _browser(self, url, title):
        box = Gtk.Box(orientation=Gtk.Orientation.VERTICAL)
        nb = Gtk.Notebook(); nb.set_scrollable(True)
        top = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=6)
        top.set_margin_top(6); top.set_margin_bottom(6); top.set_margin_start(8); top.set_margin_end(8)
        new = Gtk.Button.new_from_icon_name("tab-new-symbolic", Gtk.IconSize.BUTTON); new.set_relief(Gtk.ReliefStyle.NONE)
        new.connect("clicked", lambda _b: self._browser_tab(nb, "https://www.google.com/"))
        top.pack_start(Gtk.Label(label="Web Search"), False, False, 4)
        top.pack_end(new, False, False, 0)
        box.pack_start(top, False, False, 0); box.pack_start(nb, True, True, 0)
        self._browser_tab(nb, url)
        return box

    def _browser_tab(self, nb, url):
        page = Gtk.Box(orientation=Gtk.Orientation.VERTICAL)
        view = WebKit2.WebView(web_context=self.ctx)
        self._wire_scheme(view)
        bar = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=5)
        bar.set_margin_top(4); bar.set_margin_bottom(4); bar.set_margin_start(6); bar.set_margin_end(6)
        back = Gtk.Button.new_from_icon_name("go-previous-symbolic", Gtk.IconSize.BUTTON)
        fwd = Gtk.Button.new_from_icon_name("go-next-symbolic", Gtk.IconSize.BUTTON)
        rl = Gtk.Button.new_from_icon_name("view-refresh-symbolic", Gtk.IconSize.BUTTON)
        for b in (back, fwd, rl): b.set_relief(Gtk.ReliefStyle.NONE)
        back.connect("clicked", lambda _b: view.go_back())
        fwd.connect("clicked", lambda _b: view.go_forward())
        rl.connect("clicked", lambda _b: view.reload())
        bar.pack_start(back, False, False, 0); bar.pack_start(fwd, False, False, 0); bar.pack_start(rl, False, False, 0)
        page.pack_start(bar, False, False, 0); page.pack_start(view, True, True, 0)
        lblbox = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=6)
        lbl = Gtk.Label(label="New tab"); lbl.set_ellipsize(3); lbl.set_max_width_chars(14)
        x = Gtk.Button.new_from_icon_name("window-close-symbolic", Gtk.IconSize.MENU); x.set_relief(Gtk.ReliefStyle.NONE)
        x.connect("clicked", lambda _b: nb.remove_page(nb.page_num(page)))
        lblbox.pack_start(lbl, True, True, 0); lblbox.pack_end(x, False, False, 0); lblbox.show_all()
        view.connect("notify::title", lambda v, _p: lbl.set_text((v.get_title() or "Tab")[:18]))
        page.show_all()
        nb.set_current_page(nb.append_page(page, lblbox))
        view.load_uri(_norm(url))


class App(Gtk.Application):
    def __init__(self, port):
        super().__init__(application_id=APP_ID, flags=Gio.ApplicationFlags.FLAGS_NONE)
        self.port = port; self._win = None

    def do_activate(self):
        if self._win is None:
            self._win = Musnav(self, self.port)
        self._win.win.present()


def _serve(port):
    uvicorn.run(fastapi_app, host="127.0.0.1", port=port, log_level="warning")


def main():
    GLib.set_prgname(APP_ID)
    port = int(os.environ.get("COCKPIT_PORT") or _free_port())
    threading.Thread(target=_serve, args=(port,), daemon=True).start()
    for _ in range(80):
        try:
            socket.create_connection(("127.0.0.1", port), 0.3).close(); break
        except OSError:
            time.sleep(0.1)
    App(port).run(None)


if __name__ == "__main__":
    print("\n  Musnav AI — native desktop (product-first; web apps inside the product)\n")
    main()
