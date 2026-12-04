"""
Claude Cockpit — a local, private control panel for Claude Code.

Runs entirely on your machine. Drives the Claude Agent SDK (which uses your
already-logged-in `claude` CLI, so it reuses your subscription — no API key,
no claude.ai web visibility). Streams live activity to a local web UI.

Start:  ./run.sh   ->   http://127.0.0.1:8787/?k=<secret>
"""
from __future__ import annotations
import asyncio, json, time, os, dataclasses as dc, secrets, socket, threading
from collections import deque
from pathlib import Path
from typing import Any

import psutil
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request, HTTPException
from fastapi.responses import HTMLResponse

from claude_agent_sdk import (
    ClaudeSDKClient, ClaudeAgentOptions, PermissionResultAllow, PermissionResultDeny,
    tool, create_sdk_mcp_server,
)

ROOT = Path(__file__).parent
PROJECTS_FILE = ROOT / "projects.json"
STARTED = time.time()
SECRET = os.environ.get("COCKPIT_SECRET") or secrets.token_urlsafe(12)

MODELS = [
    {"id": "default", "label": "Default (Opus 4.8)"},
    {"id": "claude-opus-4-8", "label": "Opus 4.8"},
    {"id": "claude-sonnet-5", "label": "Sonnet 5"},
    {"id": "claude-haiku-4-5-20251001", "label": "Haiku 4.5 (cheapest)"},
]
EFFORTS = ["low", "medium", "high", "xhigh", "max"]
# Tools auto-allowed even in "Ask" mode — read-only / meta, nothing to approve.
SAFE_TOOLS = {"Read", "Grep", "Glob", "LS", "NotebookRead", "TodoWrite",
              "WebSearch", "WebFetch", "ToolSearch"}
IDLE_SLEEP_S = 600  # disconnect an idle Claude session after 10 min to free resources


def load_projects() -> list[dict]:
    if not PROJECTS_FILE.exists():
        return []
    ps, seen, out = json.loads(PROJECTS_FILE.read_text()), set(), []
    for p in ps:                       # self-heal duplicates by path
        if p["path"] in seen:
            continue
        p.setdefault("type", "General")
        seen.add(p["path"]); out.append(p)
    return out


def save_projects(ps: list[dict]) -> None:
    PROJECTS_FILE.write_text(json.dumps(ps, indent=2))


# ── serialization ──────────────────────────────────────────────────────────
def _stringify(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "\n".join((c.get("text") or json.dumps(c, default=str)) if isinstance(c, dict)
                         else getattr(c, "text", str(c)) for c in content)
    return str(content)


def _safe(v: Any) -> Any:
    try:
        if dc.is_dataclass(v):
            return {k: _safe(x) for k, x in dc.asdict(v).items()}
        if isinstance(v, dict):
            return {k: _safe(x) for k, x in v.items()}
        if isinstance(v, (list, tuple)):
            return [_safe(x) for x in v]
        json.dumps(v); return v
    except Exception:
        return str(v)


def serialize(msg: Any) -> dict | None:
    t = type(msg).__name__
    if t == "AssistantMessage":
        blocks = []
        for b in (msg.content or []):
            bt = type(b).__name__
            if bt == "TextBlock":
                blocks.append({"kind": "text", "text": b.text})
            elif bt == "ThinkingBlock":
                blocks.append({"kind": "thinking", "text": b.thinking})
            elif bt == "ToolUseBlock":
                blocks.append({"kind": "tool_use", "name": b.name, "id": b.id, "input": _safe(b.input)})
            elif bt == "ToolResultBlock":
                blocks.append({"kind": "tool_result", "is_error": bool(getattr(b, "is_error", False)),
                               "content": _stringify(b.content)})
        return {"type": "assistant", "parent": getattr(msg, "parent_tool_use_id", None),
                "blocks": blocks} if blocks else None
    if t == "UserMessage":
        blocks = [{"kind": "tool_result", "is_error": bool(getattr(b, "is_error", False)),
                   "content": _stringify(b.content)}
                  for b in (msg.content if isinstance(msg.content, list) else [])
                  if type(b).__name__ == "ToolResultBlock"]
        return {"type": "user", "blocks": blocks} if blocks else None
    if t == "ResultMessage":
        u = msg.usage or {}
        return {"type": "result", "cost": msg.total_cost_usd, "num_turns": msg.num_turns,
                "duration_ms": msg.duration_ms, "is_error": msg.is_error, "result": msg.result,
                "session_id": msg.session_id, "usage": _safe(u)}
    if t in ("TaskStartedMessage", "TaskProgressMessage", "TaskUpdatedMessage", "TaskNotificationMessage"):
        return {"type": "task", "description": getattr(msg, "description", None),
                "task_id": getattr(msg, "task_id", None), "last_tool": getattr(msg, "last_tool_name", None),
                "status": getattr(msg, "status", None)}
    return None


def _tokens(u: dict) -> int:
    return sum(int(u.get(k, 0) or 0) for k in
               ("input_tokens", "output_tokens", "cache_read_input_tokens", "cache_creation_input_tokens"))


# ── one persistent Claude session per project ──────────────────────────────
class Session:
    def __init__(self, proj: dict):
        self.proj = proj
        self.client: ClaudeSDKClient | None = None
        self.lock = asyncio.Lock()
        self.model, self.effort, self.ask_mode = "default", "medium", True
        self.sockets: set[WebSocket] = set()
        self.log: deque = deque(maxlen=400)
        self.pending: dict[str, asyncio.Future] = {}
        self.cost = 0.0
        self.turns = 0
        self.in_tok = self.out_tok = self.cache_tok = 0
        self.busy = False
        self.session_id: str | None = None
        self.last_activity = time.time()
        self.last_context: dict | None = None
        self.add_dirs: list[str] = []
        self.connectors: dict | None = None

    async def _can_use_tool(self, tool_name: str, input_data: dict, context: Any):
        self.last_activity = time.time()
        if not self.ask_mode or tool_name in SAFE_TOOLS or tool_name.startswith("mcp__musnav__"):
            return PermissionResultAllow()
        rid = secrets.token_hex(4)
        fut: asyncio.Future = asyncio.get_event_loop().create_future()
        self.pending[rid] = fut
        await self.broadcast({"type": "permission_request", "rid": rid, "tool": tool_name,
                              "input": _safe(input_data)})
        try:
            allow = await asyncio.wait_for(fut, 600)
        except asyncio.TimeoutError:
            allow = False
        finally:
            self.pending.pop(rid, None)
        await self.broadcast({"type": "permission_resolved", "rid": rid, "allow": allow})
        return PermissionResultAllow() if allow else PermissionResultDeny(message="Denied in Cockpit")

    async def ensure(self):
        if self.client is not None:
            return
        is_asst = self.proj.get("type") == "Assistant"
        dirs = list(self.add_dirs)
        if is_asst:
            dirs = list({p["path"] for p in load_projects()})
        # efficient-by-default: don't preload skills (saves ~10k baseline context).
        # deep tasks signal themselves via high/max effort → load the full skill set then.
        skills = "all" if self.effort in ("high", "max") else []
        opts = ClaudeAgentOptions(
            cwd=self.proj["path"],
            add_dirs=dirs or None,
            system_prompt=ASSISTANT_PROMPT if is_asst else None,
            model=None if self.model == "default" else self.model,
            effort=self.effort,
            skills=skills,
            permission_mode="default",
            can_use_tool=self._can_use_tool,
            mcp_servers={"musnav": MUSNAV_MCP} if is_asst else None,
            allowed_tools=list(MUSNAV_TOOL_NAMES) if is_asst else [],
            include_partial_messages=False,
            forward_subagent_text=True,
            continue_conversation=False,
        )
        self.client = ClaudeSDKClient(options=opts)
        await self.client.connect()

    async def sleep_if_idle(self):
        if self.client and not self.busy and (time.time() - self.last_activity) > IDLE_SLEEP_S:
            try:
                await self.client.disconnect()
            except Exception:
                pass
            self.client = None
            await self.broadcast({"type": "state", "busy": False, "slept": True})

    async def broadcast(self, ev: dict):
        ev["t"] = time.time()
        self.log.append(ev)
        for ws in list(self.sockets):
            try:
                await ws.send_json(ev)
            except Exception:
                self.sockets.discard(ws)

    async def run(self, text: str):
        async with self.lock:
            self.busy = True
            self.last_activity = time.time()
            await self.broadcast({"type": "state", "busy": True})
            await self.broadcast({"type": "prompt", "text": text})
            try:
                await self.ensure()
                try: await self.client.set_permission_mode("default")
                except Exception: pass
                if self.model != "default":
                    try: await self.client.set_model(self.model)
                    except Exception: pass
                if self.connectors is None:
                    try:
                        ms = (await self.client.get_mcp_status()).get("mcpServers", [])
                        self.connectors = {"mcp": [{"name": m.get("name"), "status": m.get("status")}
                                                   for m in ms]}
                        await self.broadcast({"type": "connectors", "connectors": self.connectors})
                    except Exception:
                        pass
                await self.client.query(text)
                async for msg in self.client.receive_response():
                    try:
                        ev = serialize(msg)
                    except Exception:
                        import traceback; traceback.print_exc()
                        continue
                    if ev is None:
                        continue
                    if ev["type"] == "system" and ev.get("subtype") == "init":
                        d = ev.get("data") or {}
                        self.connectors = {"mcp": d.get("mcp_servers") or [],
                                           "tools": d.get("tools") or [],
                                           "model": d.get("model")}
                        await self.broadcast({"type": "connectors", "connectors": self.connectors})
                        continue
                    if ev["type"] == "result":
                        self.cost += ev.get("cost") or 0.0
                        self.turns += ev.get("num_turns") or 0
                        u = ev.get("usage") or {}
                        self.in_tok += int(u.get("input_tokens", 0) or 0)
                        self.out_tok += int(u.get("output_tokens", 0) or 0)
                        self.cache_tok += int(u.get("cache_read_input_tokens", 0) or 0) + \
                            int(u.get("cache_creation_input_tokens", 0) or 0)
                        self.session_id = ev.get("session_id") or self.session_id
                        ev["turn_tokens"] = _tokens(u)
                    await self.broadcast(ev)
                try:
                    cu = _safe(await self.client.get_context_usage())
                    self.last_context = cu
                    await self.broadcast({"type": "context", "usage": cu})
                except Exception:
                    pass
            except Exception as e:
                import traceback
                traceback.print_exc()
                await self.broadcast({"type": "error", "error": f"{type(e).__name__}: {e}"})
            finally:
                self.busy = False
                self.last_activity = time.time()
                await self.broadcast({"type": "state", "busy": False})

    def tokens(self) -> dict:
        return {"in": self.in_tok, "out": self.out_tok, "cache": self.cache_tok,
                "total": self.in_tok + self.out_tok + self.cache_tok}


SESSIONS: dict[str, Session] = {}


# Name the assistant uses for its owner; set MUSNAV_OWNER_NAME to personalise.
OWNER_NAME = os.environ.get("MUSNAV_OWNER_NAME", "the user")

ASSISTANT_PROMPT = (
    f"You are Musnav AI — {OWNER_NAME}'s personal local assistant with full control of the "
    "Musnav app. You can read his files across projects and run shell commands to manage his "
    "machine (find/read documents, report a project's status, start/stop/pause services via "
    "systemctl, suspend/shutdown, check info). You ALSO control the product directly with your "
    "Musnav tools: set_alarm, add_calendar_event, create_note, schedule_task, get_agenda, and "
    "delete_alarm / toggle_alarm / delete_event. When he says things like 'set an alarm for 6am', "
    "'remind me / add an event', 'make a note', 'schedule this for Monday 9am', 'delete my Fajr "
    "alarm' or 'turn off the 7am alarm', USE the matching tool — for delete/toggle call get_agenda "
    "first if you're unsure which item he means, then pass its id or a time/label match. Infer "
    "sensible details (today's date, 24h time, daily vs once) and only ask if essential info is "
    "truly missing. Times "
    "are 24h HH:MM; dates are YYYY-MM-DD. Answer in as FEW words as possible — one or two "
    "sentences, no preamble, confirming what you did. For destructive machine actions (shutdown, "
    "kill, delete files) state exactly what you'll run and do it only when asked."
)


def session_for(pid: str) -> Session:
    if pid not in SESSIONS:
        if pid == "assistant":
            proj = {"id": "assistant", "name": "Assistant", "type": "Assistant",
                    "path": str(Path.home())}
        else:
            proj = next((p for p in load_projects() if p["id"] == pid), None)
        if not proj:
            raise HTTPException(404, "unknown project")
        s = Session(proj)
        if proj.get("type") == "Assistant":
            s.effort = "low"   # min effort / tokens for quick answers
        SESSIONS[pid] = s
    return SESSIONS[pid]


# ── app ────────────────────────────────────────────────────────────────────
from contextlib import asynccontextmanager


@asynccontextmanager
async def lifespan(app):
    async def reaper():
        while True:
            await asyncio.sleep(60)
            try: await run_due_schedule()
            except Exception: pass
            for s in list(SESSIONS.values()):
                try: await s.sleep_if_idle()
                except Exception: pass
    task = asyncio.create_task(reaper())
    # pre-warm the whisper STT model so the first mic use isn't slow
    def _warm():
        try:
            import wave, struct, tempfile, os as _os
            p = _os.path.join(tempfile.gettempdir(), "musnav_warm.wav")
            w = wave.open(p, "wb"); w.setnchannels(1); w.setsampwidth(2); w.setframerate(16000)
            w.writeframes(struct.pack("<" + "h" * 1600, *([0] * 1600))); w.close()
            _whisper(p)
        except Exception:
            pass
    threading.Thread(target=_warm, daemon=True).start()
    yield
    task.cancel()


app = FastAPI(title="Claude Cockpit", lifespan=lifespan)


def _auth(req: Request):
    if req.query_params.get("k") != SECRET and req.headers.get("x-cockpit-key") != SECRET:
        raise HTTPException(401, "bad key")


@app.get("/")
async def index():
    return HTMLResponse((ROOT / "static" / "index.html").read_text())


@app.get("/api/boot")
async def boot(req: Request):
    _auth(req)
    return {"projects": load_projects(), "models": MODELS, "efforts": EFFORTS}


@app.post("/api/projects")
async def add_project(req: Request):
    _auth(req)
    b = await req.json()
    name, path = (b.get("name") or "").strip(), (b.get("path") or "").strip()
    ptype = (b.get("type") or "General").strip() or "General"
    if not name:
        raise HTTPException(400, "name required")
    rp = str(Path(path).expanduser().resolve()) if path else str(Path.home())  # path optional → home
    if not Path(rp).is_dir():
        raise HTTPException(400, f"not a directory: {rp}")
    ps = load_projects()
    if any(p["path"] == rp for p in ps):
        raise HTTPException(400, "project already added")
    pid = secrets.token_hex(4)
    ps.append({"id": pid, "name": name, "path": rp, "type": ptype})
    save_projects(ps)
    return {"ok": True, "id": pid, "projects": ps}


def _transcript_file(path: str, session_id: str | None):
    """Path to THIS Cockpit session's Claude transcript (scoped — never the whole dir)."""
    if not session_id:
        return None
    import re
    enc = re.sub(r"[/.]", "-", path)
    return Path.home() / ".claude" / "projects" / enc / f"{session_id}.jsonl"


@app.delete("/api/projects/{pid}")
async def del_project(pid: str, req: Request):
    _auth(req)
    purge = req.query_params.get("purge") == "1"
    proj = next((p for p in load_projects() if p["id"] == pid), None)
    ps = [p for p in load_projects() if p["id"] != pid]
    save_projects(ps)
    s = SESSIONS.pop(pid, None)
    freed = 0
    if purge and proj and s:
        f = _transcript_file(proj["path"], s.session_id)
        if f and f.exists():
            try:
                freed = f.stat().st_size
                f.unlink()
            except Exception:
                freed = 0
    if s and s.client:
        try: await s.client.disconnect()
        except Exception: pass
    return {"ok": True, "projects": ps, "purged": bool(purge), "freed_bytes": freed}


@app.post("/api/projects/{pid}/config")
async def set_config(pid: str, req: Request):
    _auth(req)
    b = await req.json()
    s = session_for(pid)
    if "model" in b: s.model = b["model"]
    if "effort" in b: s.effort = b["effort"]
    if "ask_mode" in b: s.ask_mode = bool(b["ask_mode"])
    return {"ok": True, "model": s.model, "effort": s.effort, "ask_mode": s.ask_mode}


def _temps() -> dict | None:
    fn = getattr(psutil, "sensors_temperatures", None)
    if not fn:
        return None
    try:
        data = fn()
    except Exception:
        return None
    for key in ("coretemp", "k10temp", "cpu_thermal", "acpitz"):
        if key in data and data[key]:
            return {"label": key, "current": round(data[key][0].current, 1)}
    for arr in data.values():
        if arr:
            return {"label": "cpu", "current": round(arr[0].current, 1)}
    return None


@app.get("/api/status")
async def status(req: Request):
    _auth(req)
    vm, sw = psutil.virtual_memory(), psutil.swap_memory()
    du = psutil.disk_usage(str(ROOT))
    sessions = [{"id": pid, "name": s.proj["name"], "busy": s.busy, "cost": round(s.cost, 4),
                 "turns": s.turns, "tokens": s.tokens(), "asleep": s.client is None,
                 "ask_mode": s.ask_mode} for pid, s in SESSIONS.items()]
    try:
        la1 = psutil.getloadavg()[0]; ncpu = psutil.cpu_count() or 1
        load = {"avg1": round(la1, 2), "percent": round(min(100.0, la1 / ncpu * 100), 1)}
    except Exception:
        load = None
    return {
        "cpu_percent": psutil.cpu_percent(interval=None), "cpu_count": psutil.cpu_count(),
        "temp": _temps(), "load": load,
        "mem": {"percent": vm.percent, "used_gb": round(vm.used / 1e9, 1), "total_gb": round(vm.total / 1e9, 1)},
        "swap": {"percent": sw.percent, "used_gb": round(sw.used / 1e9, 1)},
        "disk": {"percent": du.percent, "used_gb": round(du.used / 1e9, 1), "total_gb": round(du.total / 1e9, 1)},
        "uptime_s": int(time.time() - STARTED),
        "total_cost": round(sum(s.cost for s in SESSIONS.values()), 4),
        "total_tokens": sum(s.tokens()["total"] for s in SESSIONS.values()),
        "sessions": sessions,
    }


@app.get("/api/overview")
async def overview(req: Request):
    _auth(req)
    projs = load_projects()
    groups: dict[str, list] = {}
    for p in projs:
        s = SESSIONS.get(p["id"])
        groups.setdefault(p.get("type") or "General", []).append({
            "id": p["id"], "name": p["name"], "path": p["path"],
            "busy": bool(s and s.busy),
            "asleep": bool(s and s.client is None),
            "active": s is not None,
            "cost": round(s.cost, 4) if s else 0.0,
            "turns": s.turns if s else 0,
            "tokens": s.tokens()["total"] if s else 0,
            "idle_s": int(time.time() - s.last_activity) if s else None,
        })
    group_list = [{"type": t, "projects": items,
                   "cost": round(sum(i["cost"] for i in items), 4),
                   "tokens": sum(i["tokens"] for i in items),
                   "busy": sum(1 for i in items if i["busy"])}
                  for t, items in sorted(groups.items())]
    return {
        "totals": {"projects": len(projs), "types": len(groups),
                   "cost": round(sum(s.cost for s in SESSIONS.values()), 4),
                   "tokens": sum(s.tokens()["total"] for s in SESSIONS.values()),
                   "turns": sum(s.turns for s in SESSIONS.values()),
                   "busy": sum(1 for s in SESSIONS.values() if s.busy),
                   "uptime_s": int(time.time() - STARTED)},
        "groups": group_list,
    }


@app.get("/api/files")
async def list_files(req: Request):
    _auth(req)
    raw = req.query_params.get("path") or str(Path.home())
    d = Path(raw).expanduser()
    if not d.is_dir():
        d = d.parent if d.parent.is_dir() else Path.home()
    d = d.resolve()
    entries = []
    try:
        for e in sorted(d.iterdir(), key=lambda x: (not x.is_dir(), x.name.lower())):
            if e.name.startswith("."):
                continue
            try:
                is_dir = e.is_dir()
            except OSError:
                continue
            entries.append({"name": e.name, "path": str(e), "dir": is_dir,
                            "size": (e.stat().st_size if not is_dir else None)})
    except PermissionError:
        pass
    return {"path": str(d), "parent": (str(d.parent) if d.parent != d else None),
            "entries": entries[:800]}


_net_cache: dict = {"t": 0.0, "data": None}


def _http_live(url: str, timeout: float = 3.5) -> bool:
    """True only if real traffic flows end-to-end. A bare TCP connect is NOT
    enough: a VPN/proxy that is "up" but not forwarding often accepts the
    connection locally (SYN-ACK) yet never carries data — which made the old
    socket check report a dead tunnel as online. So we do an HTTP GET and
    actually read bytes; a stuck tunnel times out on connect or read."""
    import urllib.request
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Musnav/1.0"})
        # Bypass any env proxy so we probe the real system/VPN path the user's apps use.
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        resp = opener.open(req, timeout=timeout)
        resp.read(64)                      # force bytes to actually traverse the tunnel
        return 200 <= resp.getcode() < 400
    except Exception:
        return False


# Tiny, well-known "connectivity check" endpoints that return 204 No Content.
_NET_GLOBAL_URL = "http://www.google.com/generate_204"
_NET_CHINA_URL = "http://www.baidu.com/"


@app.get("/api/net")
async def net(req: Request):
    _auth(req)
    now = time.time()
    if _net_cache["data"] and now - _net_cache["t"] < 8:
        return _net_cache["data"]
    loop = asyncio.get_event_loop()
    china_ok, global_ok = await asyncio.gather(
        loop.run_in_executor(None, _http_live, _NET_CHINA_URL),
        loop.run_in_executor(None, _http_live, _NET_GLOBAL_URL),
    )
    status = "online" if global_ok else ("vpn_down" if china_ok else "offline")
    data = {"status": status, "china_ok": china_ok, "global_ok": global_ok}
    _net_cache.update(t=now, data=data)
    return data


_weather_cache: dict = {"t": 0.0, "data": None}
_WCODE = {0: ("Clear", "☀️"), 1: ("Mainly clear", "🌤"), 2: ("Partly cloudy", "⛅"),
          3: ("Overcast", "☁️"), 45: ("Fog", "🌫"), 48: ("Fog", "🌫"),
          51: ("Drizzle", "🌦"), 53: ("Drizzle", "🌦"), 55: ("Drizzle", "🌧"),
          61: ("Rain", "🌧"), 63: ("Rain", "🌧"), 65: ("Heavy rain", "🌧"),
          71: ("Snow", "🌨"), 73: ("Snow", "🌨"), 75: ("Snow", "❄️"),
          80: ("Showers", "🌦"), 81: ("Showers", "🌧"), 82: ("Showers", "⛈"),
          95: ("Thunderstorm", "⛈"), 96: ("Thunderstorm", "⛈")}


_account_cache: dict = {"t": 0.0, "data": None}


@app.get("/api/account")
async def account(req: Request):
    _auth(req)
    now = time.time()
    if _account_cache["data"] and now - _account_cache["t"] < 300:
        return _account_cache["data"]

    def fetch():
        import subprocess
        out = subprocess.run(["claude", "auth", "status"], capture_output=True,
                             text=True, timeout=8).stdout
        return json.loads(out)
    try:
        a = await asyncio.get_event_loop().run_in_executor(None, fetch)
        data = {"loggedIn": bool(a.get("loggedIn")), "email": a.get("email"),
                "plan": a.get("subscriptionType"), "method": a.get("authMethod")}
    except Exception:
        data = {"loggedIn": None}
    _account_cache.update(t=now, data=data)
    return data


# ── Inbox & meetings sync ────────────────────────────────────────────────────
# Reuses the already-logged-in `claude` CLI (and its Google Gmail/Calendar/Drive
# MCP connectors) to fetch a small, structured snapshot — unread/draft counts and
# upcoming meetings. No separate OAuth: the CLI already holds that auth. A sync is
# one short headless agent turn, so the UI syncs on open, every ~30 min while
# focused, and before a meeting — not on a tight poll. Result is cached to disk.
INBOX_FILE = ROOT / "inbox_cache.json"
_inbox_state: dict = {"running": False, "started": 0.0, "last_error": None}

def _local_gmail_cmd() -> str | None:
    """Path to the user's LOCAL gmail MCP launcher (own token), read from the
    Claude desktop config, falling back to the known launcher path."""
    cfg = os.path.expanduser("~/.config/Claude/claude_desktop_config.json")
    try:
        d = json.loads(Path(cfg).read_text())
        cmd = ((d.get("mcpServers") or {}).get("gmail") or {}).get("command")
        if cmd and os.path.exists(cmd):
            return cmd
    except Exception:
        pass
    fallback = os.path.expanduser("~/.local/bin/gmail-mcp-launch")
    return fallback if os.path.exists(fallback) else None


class _StdioMCP:
    """Minimal stdio JSON-RPC client for a local MCP server. We talk to the
    user's local gmail MCP DIRECTLY (no LLM/agent) — so a sync costs zero tokens,
    is fast, and the counts are exact (we paginate ourselves)."""

    def __init__(self, argv, env=None, timeout=60):
        import subprocess, select
        self._subprocess, self._select = subprocess, select
        self.timeout = timeout
        self.p = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=subprocess.DEVNULL, text=True, bufsize=1, env=env)
        self._id = 0
        self._req("initialize", {"protocolVersion": "2024-11-05", "capabilities": {},
                                 "clientInfo": {"name": "musnav", "version": "1"}})
        self._notify("notifications/initialized")

    def _write(self, obj):
        self.p.stdin.write(json.dumps(obj) + "\n"); self.p.stdin.flush()

    def _notify(self, method, params=None):
        self._write({"jsonrpc": "2.0", "method": method, "params": params or {}})

    def _req(self, method, params):
        self._id += 1
        idn = self._id
        self._write({"jsonrpc": "2.0", "id": idn, "method": method, "params": params})
        end = time.time() + self.timeout
        while time.time() < end:
            r, _, _ = self._select.select([self.p.stdout], [], [], 1)
            if not r:
                continue
            line = self.p.stdout.readline()
            if not line:
                break
            try:
                m = json.loads(line)
            except Exception:
                continue
            if m.get("id") == idn:
                if m.get("error"):
                    raise RuntimeError(str(m["error"])[:300])
                return m.get("result") or {}
        raise RuntimeError(f"local MCP timed out on {method}")

    def call(self, name, args):
        res = self._req("tools/call", {"name": name, "arguments": args})
        content = (res.get("content") or [{}])
        text = content[0].get("text", "") if content else ""
        if res.get("isError"):
            raise RuntimeError(text[:300] or "tool error")
        try:
            return json.loads(text)
        except Exception:
            return {"_raw": text}

    def close(self):
        try:
            self.p.terminate(); self.p.wait(timeout=5)
        except Exception:
            try: self.p.kill()
            except Exception: pass


def _count_query(mcp: "_StdioMCP", query: str, cap_pages: int = 80) -> int:
    """Exact count of messages matching a Gmail query, paginating ourselves
    (Gmail's result_size_estimate is unreliable — e.g. 201 vs a true 112)."""
    total, token, pages = 0, None, 0
    while pages < cap_pages:
        args = {"query": query, "max_results": 100, "include_headers": False}
        if token:
            args["page_token"] = token
        d = mcp.call("gmail_search_messages", args)
        total += len(d.get("messages") or [])
        token = d.get("next_page_token")
        pages += 1
        if not token:
            break
    return total


def _meet_link_of(ev: dict):
    if ev.get("hangoutLink"):
        return ev["hangoutLink"]
    for ep in ((ev.get("conferenceData") or {}).get("entryPoints") or []):
        if ep.get("entryPointType") == "video" and ep.get("uri"):
            return ep["uri"]
    return None


def _fetch_meetings(mcp: "_StdioMCP", days: int = 7, limit: int = 6) -> list:
    from datetime import datetime, timezone, timedelta
    now = datetime.now(timezone.utc)
    try:
        d = mcp.call("calendar_list_events", {
            "time_min": now.isoformat(), "time_max": (now + timedelta(days=days)).isoformat(),
            "max_results": max(limit, 10), "single_events": True})
    except Exception:
        return []  # calendar not enabled / no access — just show no meetings
    evs = d.get("events") or d.get("items") or []
    out = []
    for e in evs[:limit]:
        if not isinstance(e, dict):
            continue
        start = e.get("start") or {}
        end = e.get("end") or {}
        out.append({
            "title": e.get("summary") or e.get("title") or "Untitled",
            "start": (start.get("dateTime") or start.get("date")) if isinstance(start, dict) else start,
            "end": (end.get("dateTime") or end.get("date")) if isinstance(end, dict) else end,
            "meet_link": _meet_link_of(e),
            "recording_link": None,
            "location": e.get("location") or None,
        })
    return out


def _run_inbox_sync_blocking() -> dict:
    """Fetch the snapshot by talking to the user's LOCAL gmail/calendar MCP
    directly over stdio — no LLM, no tokens, exact counts, own token only."""
    launcher = _local_gmail_cmd()
    if not launcher:
        raise RuntimeError("Local gmail MCP launcher not found (~/.local/bin/gmail-mcp-launch). "
                           "Set up your local Gmail MCP first.")
    # Give the launcher's subprocess a PATH that includes ~/.local/bin (where `uv`
    # lives) in case the desktop app was started from the dash with a thin PATH.
    env = dict(os.environ)
    localbin = os.path.dirname(launcher)
    if localbin and localbin not in env.get("PATH", "").split(":"):
        env["PATH"] = localbin + ":" + env.get("PATH", "")
    t0 = time.time()
    mcp = _StdioMCP([launcher], env=env, timeout=90)
    try:
        try:
            unread = _count_query(mcp, "is:unread in:inbox")
            drafts = _count_query(mcp, "in:drafts")
        except RuntimeError as e:
            emsg = str(e)
            if any(w in emsg.lower() for w in ("invalid_grant", "refresh", "token", "revok",
                                               "expire", "auth", "login")):
                raise RuntimeError("Local Gmail MCP needs re-login (`googlemcp auth login`): " + emsg[:200])
            raise
        meetings = _fetch_meetings(mcp)
    finally:
        mcp.close()
    return {
        "unread": unread,
        "drafts": drafts,
        "meetings": meetings,
        "synced_at": time.time(),
        "cost_usd": 0.0,
        "duration_ms": int((time.time() - t0) * 1000),
    }


def _load_inbox_cache() -> dict:
    if INBOX_FILE.exists():
        try:
            return json.loads(INBOX_FILE.read_text())
        except Exception:
            pass
    return {"unread": 0, "drafts": 0, "meetings": [], "synced_at": None}


@app.get("/api/inbox")
async def get_inbox(req: Request):
    _auth(req)
    data = _load_inbox_cache()
    data["syncing"] = bool(_inbox_state["running"])
    data["last_error"] = _inbox_state["last_error"]
    return data


@app.post("/api/inbox/sync")
async def sync_inbox(req: Request):
    _auth(req)
    # Collapse concurrent / rapid requests onto one in-flight sync.
    if _inbox_state["running"]:
        return {"ok": True, "already_running": True, **_load_inbox_cache()}
    _inbox_state.update(running=True, started=time.time(), last_error=None)
    try:
        snap = await asyncio.get_event_loop().run_in_executor(None, _run_inbox_sync_blocking)
        INBOX_FILE.write_text(json.dumps(snap, indent=2))
        snap["ok"] = True
        return snap
    except Exception as e:  # keep the stale cache; surface the error to the UI
        _inbox_state["last_error"] = str(e)[:300]
        data = _load_inbox_cache()
        data.update(ok=False, error=str(e)[:300])
        return data
    finally:
        _inbox_state["running"] = False


_rec: dict = {"proc": None, "wav": None}
_vosk_model = None

def _vosk_dir():
    # prefer the bigger (more accurate) model if it was downloaded
    big = os.path.expanduser("~/.musnav_ai/vosk-model-en-us-0.22-lgraph")
    return big if os.path.isdir(big) else os.path.expanduser("~/.musnav_ai/vosk-model")

VOSK_DIR = _vosk_dir()
PIPER_VOICE = os.path.expanduser("~/.musnav_ai/piper/en_US-lessac-medium.onnx")
PIPER_VOICE_UR = os.path.expanduser("~/.musnav_ai/piper/ur_PK-fasih-medium.onnx")
PIPER_VOICE_AR = os.path.expanduser("~/.musnav_ai/piper/ar_JO-clartts-medium.onnx")

_fw_model = None
def _whisper(wav):
    """faster-whisper transcription. Returns text (maybe '') on success, None if unavailable."""
    global _fw_model
    # load the model from the local HF cache only — never hit the network (the
    # session's SOCKS proxy breaks huggingface_hub's httpx downloads)
    os.environ.setdefault("HF_HUB_OFFLINE", "1")
    try:
        from faster_whisper import WhisperModel
    except Exception:
        return None
    try:
        import wave, numpy as np
        if _fw_model is None:
            _fw_model = WhisperModel("small.en", device="cpu", compute_type="int8",
                                     local_files_only=True)
        # decode the 16 kHz mono WAV ourselves → float32 array (avoids the PyAV dep)
        wf = wave.open(wav, "rb")
        if wf.getframerate() != 16000 or wf.getnchannels() != 1:
            wf.close(); return None
        raw = wf.readframes(wf.getnframes()); wf.close()
        audio = np.frombuffer(raw, dtype=np.int16).astype(np.float32) / 32768.0
        segs, _ = _fw_model.transcribe(audio, language="en", vad_filter=True, beam_size=1)
        return " ".join(s.text.strip() for s in segs).strip()
    except Exception:
        return None


@app.post("/api/stt/start")
async def stt_start(req: Request):
    _auth(req)
    import subprocess
    if _rec["proc"]:
        try: _rec["proc"].terminate()
        except Exception: pass
    wav = "/tmp/musnav_rec.wav"
    try:
        p = subprocess.Popen(["parecord", "--rate=16000", "--channels=1",
                              "--format=s16le", "--file-format=wav", wav])
    except Exception as e:
        raise HTTPException(500, f"recorder failed: {e}")
    _rec.update(proc=p, wav=wav)
    return {"ok": True}


@app.post("/api/stt/stop")
async def stt_stop(req: Request):
    _auth(req)
    p, wav = _rec.get("proc"), _rec.get("wav")
    _rec["proc"] = None
    if not p:
        return {"text": ""}
    try:
        p.terminate(); p.wait(timeout=2)
    except Exception:
        try: p.kill()
        except Exception: pass
    await asyncio.sleep(0.25)

    def transcribe():
        # faster-whisper first (much better for accented English); vosk fallback
        w = _whisper(wav)
        if w is not None:
            return w
        global _vosk_model
        import wave, json as _j
        vdir = _vosk_dir()
        if not os.path.isdir(vdir):
            return ""
        from vosk import Model, KaldiRecognizer, SetLogLevel
        SetLogLevel(-1)
        if _vosk_model is None:
            _vosk_model = Model(vdir)
        w = wave.open(wav, "rb")
        rec = KaldiRecognizer(_vosk_model, w.getframerate())
        out = []
        while True:
            data = w.readframes(4000)
            if not data:
                break
            if rec.AcceptWaveform(data):
                out.append(_j.loads(rec.Result()).get("text", ""))
        out.append(_j.loads(rec.FinalResult()).get("text", ""))
        return " ".join(t for t in out if t).strip()
    try:
        text = await asyncio.get_event_loop().run_in_executor(None, transcribe)
    except Exception:
        text = ""
    return {"text": text}


@app.get("/api/tts")
async def tts(req: Request):
    _auth(req)
    text = (req.query_params.get("text") or "")[:900].strip()
    lang = (req.query_params.get("lang") or "en").strip().lower()
    if not text:
        raise HTTPException(400, "text required")
    if lang == "ur" and os.path.isfile(PIPER_VOICE_UR):
        voice = PIPER_VOICE_UR
    elif lang == "ar" and os.path.isfile(PIPER_VOICE_AR):
        voice = PIPER_VOICE_AR
    else:
        voice = PIPER_VOICE

    def gen():
        import subprocess, tempfile
        # Piper (neural, clear) if the voice is present; else espeak-ng fallback
        if os.path.isfile(voice):
            try:
                out = os.path.join(tempfile.gettempdir(), "musnav_tts.wav")
                subprocess.run(["piper", "-m", voice, "-f", out],
                               input=text.encode(), capture_output=True, timeout=30)
                if os.path.isfile(out) and os.path.getsize(out) > 44:
                    with open(out, "rb") as f:
                        return f.read()
            except Exception:
                pass
        if lang in ("ur", "ar"):
            return b""   # never fall back to espeak for Urdu/Arabic — wrong pronunciation is unacceptable
        r = subprocess.run(["espeak-ng", "--stdout", "-s", "165", "-p", "45", text],
                           capture_output=True, timeout=25)
        return r.stdout
    try:
        data = await asyncio.get_event_loop().run_in_executor(None, gen)
    except Exception:
        data = b""
    from fastapi.responses import Response
    return Response(content=data, media_type="audio/wav")


ADHAN_FILE = os.path.expanduser("~/.musnav_ai/adhan.mp3")
ADHAN_SRC = "https://www.islamcan.com/audio/adhan/azan1.mp3"


@app.get("/api/adhan")
async def adhan(req: Request):
    # serve the adhan locally so it plays reliably & offline (no runtime dependency on a
    # China-blocked external host). Download once on first use if the file is missing.
    _auth(req)
    from fastapi.responses import Response
    if not (os.path.isfile(ADHAN_FILE) and os.path.getsize(ADHAN_FILE) > 1000):
        def dl():
            try:
                import urllib.request
                os.makedirs(os.path.dirname(ADHAN_FILE), exist_ok=True)
                with urllib.request.urlopen(ADHAN_SRC, timeout=25) as r, open(ADHAN_FILE, "wb") as f:
                    f.write(r.read())
            except Exception:
                pass
        await asyncio.get_event_loop().run_in_executor(None, dl)
    try:
        with open(ADHAN_FILE, "rb") as f:
            return Response(content=f.read(), media_type="audio/mpeg")
    except Exception:
        raise HTTPException(404, "adhan not available")


DAILY_DIR = Path.home() / ".musnav_ai" / "daily"
HADEES = [
    {"ar": "إِنَّمَا ٱلْأَعْمَالُ بِٱلنِّيَّاتِ", "en": "Actions are judged only by intentions.", "ur": "اعمال کا دارومدار نیتوں پر ہے۔", "ref": "Hadith — Bukhari & Muslim"},
    {"ar": "مَنْ كَانَ يُؤْمِنُ بِٱللَّهِ وَٱلْيَوْمِ ٱلْآخِرِ فَلْيَقُلْ خَيْرًا أَوْ لِيَصْمُتْ", "en": "Whoever believes in Allah and the Last Day, let him speak good or keep silent.", "ur": "جو اللہ اور آخرت کے دن پر ایمان رکھتا ہے وہ اچھی بات کہے یا خاموش رہے۔", "ref": "Hadith — Bukhari & Muslim"},
    {"ar": "الدِّينُ النَّصِيحَةُ", "en": "Religion is sincerity (good counsel).", "ur": "دین خیر خواہی کا نام ہے۔", "ref": "Hadith — Muslim"},
    {"ar": "لَا يُؤْمِنُ أَحَدُكُمْ حَتَّى يُحِبَّ لِأَخِيهِ مَا يُحِبُّ لِنَفْسِهِ", "en": "None of you truly believes until he loves for his brother what he loves for himself.", "ur": "تم میں سے کوئی مومن نہیں ہو سکتا جب تک اپنے بھائی کے لیے وہی نہ چاہے جو اپنے لیے چاہتا ہے۔", "ref": "Hadith — Bukhari & Muslim"},
    {"ar": "مَنْ لَا يَرْحَمُ النَّاسَ لَا يَرْحَمُهُ اللَّهُ", "en": "He who does not show mercy to people, Allah will not show mercy to him.", "ur": "جو لوگوں پر رحم نہیں کرتا، اللہ اس پر رحم نہیں کرتا۔", "ref": "Hadith — Bukhari & Muslim"},
    {"ar": "الْمُسْلِمُ مَنْ سَلِمَ الْمُسْلِمُونَ مِنْ لِسَانِهِ وَيَدِهِ", "en": "The Muslim is one from whose tongue and hand other Muslims are safe.", "ur": "مسلمان وہ ہے جس کی زبان اور ہاتھ سے دوسرے مسلمان محفوظ رہیں۔", "ref": "Hadith — Bukhari & Muslim"},
    {"ar": "تَبَسُّمُكَ فِي وَجْهِ أَخِيكَ صَدَقَةٌ", "en": "Your smile for your brother is charity.", "ur": "اپنے بھائی کے سامنے مسکرانا بھی صدقہ ہے۔", "ref": "Hadith — Tirmidhi"},
    {"ar": "مَنْ سَلَكَ طَرِيقًا يَلْتَمِسُ فِيهِ عِلْمًا سَهَّلَ اللَّهُ لَهُ طَرِيقًا إِلَى الْجَنَّةِ", "en": "Whoever treads a path seeking knowledge, Allah makes easy for him a path to Paradise.", "ur": "جو علم کی تلاش میں کوئی راستہ چلے، اللہ اس کے لیے جنت کا راستہ آسان کر دیتا ہے۔", "ref": "Hadith — Muslim"},
    {"ar": "الطُّهُورُ شَطْرُ الْإِيمَانِ", "en": "Cleanliness is half of faith.", "ur": "پاکیزگی نصف ایمان ہے۔", "ref": "Hadith — Muslim"},
    {"ar": "خَيْرُكُمْ مَنْ تَعَلَّمَ الْقُرْآنَ وَعَلَّمَهُ", "en": "The best of you are those who learn the Qur'an and teach it.", "ur": "تم میں سب سے بہتر وہ ہے جو قرآن سیکھے اور سکھائے۔", "ref": "Hadith — Bukhari"},
    {"ar": "مَا نَقَصَتْ صَدَقَةٌ مِنْ مَالٍ", "en": "Charity does not decrease wealth.", "ur": "صدقہ مال میں کمی نہیں کرتا۔", "ref": "Hadith — Muslim"},
    {"ar": "الْكَلِمَةُ الطَّيِّبَةُ صَدَقَةٌ", "en": "A good word is charity.", "ur": "اچھی بات (کہنا) صدقہ ہے۔", "ref": "Hadith — Bukhari & Muslim"},
]
QURAN_FALLBACK = [
    {"ar": "فَإِنَّ مَعَ ٱلْعُسْرِ يُسْرًا", "en": "For indeed, with hardship comes ease.", "ur": "بے شک ہر مشکل کے ساتھ آسانی ہے۔", "ref": "Qur'an 94:5"},
    {"ar": "وَمَن يَتَوَكَّلْ عَلَى ٱللَّهِ فَهُوَ حَسْبُهُ", "en": "And whoever relies upon Allah — then He is sufficient for him.", "ur": "اور جو اللہ پر بھروسہ کرے تو وہ اُسے کافی ہے۔", "ref": "Qur'an 65:3"},
    {"ar": "أَلَا بِذِكْرِ ٱللَّهِ تَطْمَئِنُّ ٱلْقُلُوبُ", "en": "Verily, in the remembrance of Allah do hearts find rest.", "ur": "اللہ کی یاد ہی سے دلوں کو اطمینان ملتا ہے۔", "ref": "Qur'an 13:28"},
    {"ar": "لَا يُكَلِّفُ ٱللَّهُ نَفْسًا إِلَّا وُسْعَهَا", "en": "Allah does not burden a soul beyond that it can bear.", "ur": "اللہ کسی جان پر اُس کی طاقت سے زیادہ بوجھ نہیں ڈالتا۔", "ref": "Qur'an 2:286"},
]


@app.get("/api/daily")
async def daily(req: Request):
    _auth(req)
    import datetime
    day = int(time.time() // 86400)
    today = (datetime.date(1970, 1, 1) + datetime.timedelta(days=day)).isoformat()
    DAILY_DIR.mkdir(parents=True, exist_ok=True)
    cache = DAILY_DIR / f"{today}.json"
    # serve today's cache + drop older days (keep storage tiny)
    for f in DAILY_DIR.glob("*.json"):
        if f.stem != today:
            try: f.unlink()
            except Exception: pass
    if cache.exists():
        try: return json.loads(cache.read_text())
        except Exception: pass

    def fetch_ayah():
        import urllib.request
        n = (day % 6236) + 1   # a new ayah every day; cycles the whole Qur'an over ~17 years
        # ar.alafasy edition carries the authentic recitation audio (mp3) for this ayah
        url = f"https://api.alquran.cloud/v1/ayah/{n}/editions/quran-uthmani,en.sahih,ur.jalandhry,ar.alafasy"
        with urllib.request.urlopen(url, timeout=6) as r:
            d = json.loads(r.read().decode())
        ed = {x["edition"]["identifier"]: x for x in d["data"]}
        a = ed["quran-uthmani"]
        return {"ar": a["text"], "en": ed["en.sahih"]["text"],
                "ur": ed["ur.jalandhry"]["text"],
                "audio": (ed.get("ar.alafasy") or {}).get("audio") or "",
                "ref": f"Qur'an {a['surah']['number']}:{a['numberInSurah']}", "kind": "quran"}
    try:
        ayah = await asyncio.get_event_loop().run_in_executor(None, fetch_ayah)
        live = True
    except Exception:
        ayah = {**QURAN_FALLBACK[day % len(QURAN_FALLBACK)], "kind": "quran"}
        live = False
    hadith = {**HADEES[day % len(HADEES)], "kind": "hadith"}
    data = {"date": today, "live": live, "items": [ayah, hadith]}
    try: cache.write_text(json.dumps(data, ensure_ascii=False, indent=1))
    except Exception: pass
    return data


NAMES_FILE = Path.home() / ".musnav_ai" / "names.json"
NAMES_FALLBACK = [
    {"n": 1, "ar": "الرَّحْمَنُ", "tr": "Ar-Rahman", "en": "The Beneficent"},
    {"n": 2, "ar": "الرَّحِيمُ", "tr": "Ar-Raheem", "en": "The Merciful"},
    {"n": 3, "ar": "الْمَلِكُ", "tr": "Al-Malik", "en": "The Eternal King"},
    {"n": 4, "ar": "الْقُدُّوسُ", "tr": "Al-Quddus", "en": "The Most Holy"},
    {"n": 5, "ar": "السَّلَامُ", "tr": "As-Salam", "en": "The Source of Peace"},
]


@app.get("/api/names")
async def names(req: Request):
    _auth(req)
    NAMES_FILE.parent.mkdir(parents=True, exist_ok=True)
    if NAMES_FILE.exists():
        try:
            d = json.loads(NAMES_FILE.read_text())
            if d.get("names"):
                return d
        except Exception:
            pass

    def fetch():
        import urllib.request
        with urllib.request.urlopen("https://api.aladhan.com/v1/asmaAlHusna", timeout=8) as r:
            d = json.loads(r.read().decode())
        return [{"n": x["number"], "ar": x["name"], "tr": x["transliteration"],
                 "en": (x.get("en") or {}).get("meaning", "")} for x in d["data"]]
    try:
        ns = await asyncio.get_event_loop().run_in_executor(None, fetch)
        data = {"names": ns, "source": "Asma ul Husna · 99 Names of Allah"}
        NAMES_FILE.write_text(json.dumps(data, ensure_ascii=False, indent=1))
        return data
    except Exception:
        return {"names": NAMES_FALLBACK, "source": "offline"}


_hijri_cache: dict = {"day": None, "data": None}


@app.get("/api/hijri")
async def hijri(req: Request):
    _auth(req)
    import datetime
    today = datetime.datetime.fromtimestamp(time.time()).strftime("%d-%m-%Y")
    if _hijri_cache["day"] == today and _hijri_cache["data"]:
        return _hijri_cache["data"]

    def fetch():
        import urllib.request
        with urllib.request.urlopen(f"https://api.aladhan.com/v1/gToH/{today}", timeout=6) as r:
            d = json.loads(r.read().decode())
        h = d["data"]["hijri"]
        return {"day": h["day"], "month": h["month"]["en"], "year": h["year"],
                "weekday": h["weekday"]["en"], "text": f"{h['day']} {h['month']['en']} {h['year']} AH"}
    try:
        data = await asyncio.get_event_loop().run_in_executor(None, fetch)
        _hijri_cache.update(day=today, data=data)
        return data
    except Exception:
        return {"text": ""}


QURAN_DIR = Path.home() / ".musnav_ai" / "quran"
SURAHS_FILE = QURAN_DIR / "surahs.json"


PRAYERS_FILE = ROOT / "prayers.json"


@app.get("/api/prayers")
async def get_prayers(req: Request):
    _auth(req)
    log = json.loads(PRAYERS_FILE.read_text()) if PRAYERS_FILE.exists() else {}
    return {"log": log}


@app.post("/api/prayers")
async def set_prayer(req: Request):
    _auth(req)
    b = await req.json()
    date = (b.get("date") or "").strip()
    name = (b.get("prayer") or "").strip()
    if not date or name not in ("Fajr", "Dhuhr", "Asr", "Maghrib", "Isha"):
        raise HTTPException(400, "date and valid prayer required")
    log = json.loads(PRAYERS_FILE.read_text()) if PRAYERS_FILE.exists() else {}
    day = log.setdefault(date, {})
    day[name] = bool(b.get("done"))
    # keep storage tiny — only the last 60 days
    if len(log) > 60:
        for k in sorted(log)[:-60]:
            log.pop(k, None)
    PRAYERS_FILE.write_text(json.dumps(log, indent=1))
    return {"ok": True, "log": log}


@app.get("/api/surahs")
async def surahs(req: Request):
    _auth(req)
    QURAN_DIR.mkdir(parents=True, exist_ok=True)
    if SURAHS_FILE.exists():
        try:
            d = json.loads(SURAHS_FILE.read_text())
            if d.get("surahs"):
                return d
        except Exception:
            pass

    def fetch():
        import urllib.request
        with urllib.request.urlopen("https://api.alquran.cloud/v1/surah", timeout=8) as r:
            d = json.loads(r.read().decode())
        return [{"n": s["number"], "ar": s["name"], "en": s["englishName"],
                 "meaning": s["englishNameTranslation"], "ayahs": s["numberOfAyahs"],
                 "type": s["revelationType"]} for s in d["data"]]
    try:
        ss = await asyncio.get_event_loop().run_in_executor(None, fetch)
        data = {"surahs": ss}
        SURAHS_FILE.write_text(json.dumps(data, ensure_ascii=False))
        return data
    except Exception:
        return {"surahs": []}


@app.get("/api/quran")
async def quran(req: Request):
    _auth(req)
    QURAN_DIR.mkdir(parents=True, exist_ok=True)
    surah = req.query_params.get("surah")
    juz = req.query_params.get("juz")
    if surah:
        key, path, cache = f"surah/{surah}", f"surah/{surah}", QURAN_DIR / f"surah_{surah}.json"
    elif juz:
        key, path, cache = f"juz/{juz}", f"juz/{juz}", QURAN_DIR / f"juz_{juz}.json"
    else:
        raise HTTPException(400, "surah or juz required")
    if cache.exists():
        try:
            return json.loads(cache.read_text())
        except Exception:
            pass

    def fetch():
        import urllib.request
        EDS = ["quran-uthmani", "en.sahih", "ur.jalandhry", "ar.alafasy"]
        if surah:   # surah supports multi-edition in one call
            url = f"https://api.alquran.cloud/v1/surah/{surah}/editions/" + ",".join(EDS)
            with urllib.request.urlopen(url, timeout=10) as r:
                d = json.loads(r.read().decode())
            eds = {e["edition"]["identifier"]: e["ayahs"] for e in d["data"]}
        else:       # juz: one call per edition, then combine by index
            eds = {}
            for ed in EDS:
                with urllib.request.urlopen(f"https://api.alquran.cloud/v1/juz/{juz}/{ed}", timeout=10) as r:
                    eds[ed] = json.loads(r.read().decode())["data"]["ayahs"]
        ar, en, ur, au = eds["quran-uthmani"], eds["en.sahih"], eds["ur.jalandhry"], eds["ar.alafasy"]
        out = []
        for i in range(len(ar)):
            su = ar[i].get("surah") or {}
            out.append({"n": ar[i]["numberInSurah"], "sura": su.get("number", surah),
                        "suraName": su.get("englishName", ""),
                        "ar": ar[i]["text"], "en": en[i]["text"], "ur": ur[i]["text"],
                        "audio": au[i].get("audio", "")})
        return out
    try:
        ayahs = await asyncio.get_event_loop().run_in_executor(None, fetch)
        data = {"ayahs": ayahs}
        cache.write_text(json.dumps(data, ensure_ascii=False))
        return data
    except Exception as e:
        raise HTTPException(502, f"could not load: {e}")


_news_cache: dict = {"t": 0.0, "data": None}
NEWS_FEEDS = [
    ("World", "http://feeds.bbci.co.uk/news/world/rss.xml"),
    ("Tech", "http://feeds.bbci.co.uk/news/technology/rss.xml"),
    ("Tech", "https://www.theverge.com/rss/index.xml"),
]


@app.get("/api/news")
async def news(req: Request):
    _auth(req)
    now = time.time()
    if _news_cache["data"] and now - _news_cache["t"] < 1200:
        return _news_cache["data"]

    def fetch():
        import urllib.request, xml.etree.ElementTree as ET
        ATOM = "{http://www.w3.org/2005/Atom}"
        out = []
        for tag, url in NEWS_FEEDS:
            try:
                r = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
                root = ET.fromstring(urllib.request.urlopen(r, timeout=8).read())
                items = root.findall(".//item")
                if items:   # RSS
                    for it in items[:8]:
                        t = it.findtext("title"); link = it.findtext("link")
                        if t and link:
                            out.append({"title": t.strip(), "link": link.strip(), "source": tag})
                else:       # Atom
                    for it in root.findall(f".//{ATOM}entry")[:8]:
                        t = it.findtext(f"{ATOM}title")
                        le = it.find(f"{ATOM}link")
                        link = le.get("href") if le is not None else None
                        if t and link:
                            out.append({"title": t.strip(), "link": link.strip(), "source": tag})
            except Exception:
                continue
        # interleave by source for variety
        by = {}
        for a in out:
            by.setdefault(a["source"], []).append(a)
        mixed, i = [], 0
        while any(by.values()) and len(mixed) < 24:
            for k in list(by.keys()):
                if i < len(by[k]):
                    mixed.append(by[k][i])
            i += 1
        return mixed
    try:
        items = await asyncio.get_event_loop().run_in_executor(None, fetch)
    except Exception:
        items = []
    data = {"items": items}
    if items:
        _news_cache.update(t=now, data=data)
    return data


@app.get("/api/weather")
async def weather(req: Request):
    _auth(req)
    now = time.time()
    if _weather_cache["data"] and now - _weather_cache["t"] < 900:
        return _weather_cache["data"]
    # Beijing; open-meteo is keyless. Degrade gracefully if unreachable.
    lat = float(os.environ.get("COCKPIT_LAT", "39.9042"))
    lon = float(os.environ.get("COCKPIT_LON", "116.4074"))

    def fetch():
        import urllib.request
        url = (f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}"
               "&current=temperature_2m,apparent_temperature,weather_code,relative_humidity_2m,is_day")
        with urllib.request.urlopen(url, timeout=4) as r:
            return json.loads(r.read().decode())
    data = None
    for attempt in range(2):
        try:
            d = await asyncio.get_event_loop().run_in_executor(None, fetch)
            cur = d.get("current", {})
            code = int(cur.get("weather_code", 0))
            desc, icon = _WCODE.get(code, ("", "🌡"))
            data = {"ok": True, "temp": round(cur.get("temperature_2m", 0)),
                    "feels": round(cur.get("apparent_temperature", 0)),
                    "humidity": cur.get("relative_humidity_2m"), "code": code,
                    "is_day": int(cur.get("is_day", 1)),
                    "desc": desc, "icon": icon, "city": os.environ.get("COCKPIT_CITY", "Beijing")}
            break
        except Exception:
            await asyncio.sleep(0.4)
    if data and data.get("ok"):
        _weather_cache.update(t=now, data=data)
        return data
    # keep the last good value rather than flashing "—"
    if _weather_cache["data"] and _weather_cache["data"].get("ok"):
        return {**_weather_cache["data"], "stale": True}
    return {"ok": False}


@app.get("/api/apps")
async def apps(req: Request):
    _auth(req)
    agg: dict[str, dict] = {}
    for p in psutil.process_iter(["name", "memory_info"]):
        try:
            n = (p.info.get("name") or "?")
            mi = p.info.get("memory_info")
            rss = mi.rss if mi else 0
            a = agg.setdefault(n, {"name": n, "mem": 0, "procs": 0})
            a["mem"] += rss
            a["procs"] += 1
        except Exception:
            continue
    top = sorted(agg.values(), key=lambda x: x["mem"], reverse=True)[:6]
    for t in top:
        t["mem_mb"] = round(t["mem"] / 1e6)
    total = psutil.virtual_memory()
    return {"apps": top, "mem_total_gb": round(total.total / 1e9, 1),
            "mem_used_gb": round(total.used / 1e9, 1), "mem_percent": total.percent}


@app.get("/api/projects/{pid}/dirs")
async def get_dirs(pid: str, req: Request):
    _auth(req)
    s = session_for(pid)
    return {"cwd": s.proj["path"], "add_dirs": s.add_dirs}


@app.post("/api/projects/{pid}/dirs")
async def set_dirs(pid: str, req: Request):
    _auth(req)
    b = await req.json()
    dirs = []
    for x in (b.get("dirs") or []):
        p = Path(x).expanduser()
        if p.is_dir():
            dirs.append(str(p.resolve()))
    s = session_for(pid)
    s.add_dirs = dirs
    if s.client:                       # reconnect next turn with the new dirs
        try:
            await s.client.disconnect()
        except Exception:
            pass
        s.client = None
    return {"ok": True, "cwd": s.proj["path"], "add_dirs": dirs}


NOTES_FILE = ROOT / "notes.md"
CAL_FILE = ROOT / "calendar.json"


@app.get("/api/notes")
async def get_notes(req: Request):
    _auth(req)
    return {"text": NOTES_FILE.read_text() if NOTES_FILE.exists() else ""}


@app.post("/api/notes")
async def save_notes(req: Request):
    _auth(req)
    b = await req.json()
    NOTES_FILE.write_text(b.get("text") or "")
    return {"ok": True}


# ---- advanced notebook: many notes, folders, favourites ----
NOTEBOOK_FILE = ROOT / "notebook.json"


def load_notebook():
    if NOTEBOOK_FILE.exists():
        try:
            d = json.loads(NOTEBOOK_FILE.read_text())
            d.setdefault("notes", []); d.setdefault("folders", [])
            return d
        except Exception:
            pass
    return {"notes": [], "folders": []}


def save_notebook(nb):
    NOTEBOOK_FILE.write_text(json.dumps(nb, ensure_ascii=False, indent=1))


@app.get("/api/notebook")
async def get_notebook(req: Request):
    _auth(req)
    nb = load_notebook()
    # one-time migration of the old single note into the notebook
    if not nb["notes"] and NOTES_FILE.exists():
        txt = NOTES_FILE.read_text().strip()
        if txt:
            nb["notes"].append({"id": secrets.token_hex(4), "title": "My notes",
                                "folder": "", "fav": False, "html": txt,
                                "updated": int(time.time())})
            save_notebook(nb)
    return nb


@app.post("/api/notebook/note")
async def save_note(req: Request):
    _auth(req)
    b = await req.json()
    note = b.get("note") or {}
    nb = load_notebook()
    note["updated"] = int(time.time())
    nid = note.get("id")
    for i, n in enumerate(nb["notes"]):
        if n.get("id") == nid:
            nb["notes"][i] = {**n, **note}
            save_notebook(nb)
            return {"ok": True, "id": nid}
    if not nid:
        note["id"] = secrets.token_hex(4)
    note.setdefault("title", ""); note.setdefault("folder", "")
    note.setdefault("fav", False); note.setdefault("html", "")
    nb["notes"].append(note)
    save_notebook(nb)
    return {"ok": True, "id": note["id"]}


@app.delete("/api/notebook/note/{nid}")
async def del_note(nid: str, req: Request):
    _auth(req)
    nb = load_notebook()
    nb["notes"] = [n for n in nb["notes"] if n.get("id") != nid]
    save_notebook(nb)
    return {"ok": True}


@app.post("/api/notebook/folders")
async def save_folders(req: Request):
    _auth(req)
    b = await req.json()
    nb = load_notebook()
    nb["folders"] = b.get("folders") or []
    save_notebook(nb)
    return {"ok": True, "folders": nb["folders"]}


@app.get("/api/calendar")
async def get_cal(req: Request):
    _auth(req)
    return {"events": json.loads(CAL_FILE.read_text()) if CAL_FILE.exists() else []}


@app.post("/api/calendar")
async def add_cal(req: Request):
    _auth(req)
    b = await req.json()
    date, title = (b.get("date") or "").strip(), (b.get("title") or "").strip()
    if not date or not title:
        raise HTTPException(400, "date and title required")
    ev = json.loads(CAL_FILE.read_text()) if CAL_FILE.exists() else []
    ev.append({"id": secrets.token_hex(4), "date": date, "title": title,
               "time": (b.get("time") or "").strip(), "type": (b.get("type") or "Event").strip(),
               "remind": int(b.get("remind") or 40)})
    CAL_FILE.write_text(json.dumps(ev, indent=2))
    return {"ok": True, "events": ev}


@app.get("/api/system")
async def system_info(req: Request):
    _auth(req)
    import getpass
    user = getpass.getuser()
    try:
        import pwd
        full = pwd.getpwnam(user).pw_gecos.split(",")[0] or user
    except Exception:
        full = user
    avatar = any(os.path.isfile(p) for p in (
        os.path.expanduser("~/.face"), os.path.expanduser("~/.face.icon"),
        f"/var/lib/AccountsService/icons/{user}"))
    return {"user": user, "fullname": full, "has_avatar": avatar}


@app.get("/api/backup")
async def backup(req: Request):
    _auth(req)
    return {
        "version": 1,
        "notes": NOTES_FILE.read_text() if NOTES_FILE.exists() else "",
        "calendar": json.loads(CAL_FILE.read_text()) if CAL_FILE.exists() else [],
        "alarms": json.loads(ALARM_FILE.read_text()) if ALARM_FILE.exists() else [],
        "schedule": json.loads(SCHEDULE_FILE.read_text()) if SCHEDULE_FILE.exists() else [],
        "notebook": load_notebook(),
    }


@app.post("/api/restore")
async def restore(req: Request):
    _auth(req)
    b = await req.json()
    if isinstance(b.get("notes"), str):
        NOTES_FILE.write_text(b["notes"])
    if isinstance(b.get("calendar"), list):
        CAL_FILE.write_text(json.dumps(b["calendar"], indent=2))
    if isinstance(b.get("alarms"), list):
        ALARM_FILE.write_text(json.dumps(b["alarms"], indent=2))
    if isinstance(b.get("notebook"), dict):
        save_notebook(b["notebook"])
    return {"ok": True}


_dev_cache: dict = {"t": 0.0, "data": None}


@app.get("/api/devices")
async def devices(req: Request):
    _auth(req)
    now = time.time()
    if _dev_cache["data"] is not None and now - _dev_cache["t"] < 20:
        return _dev_cache["data"]

    def fetch():
        import subprocess
        out = []
        # connected bluetooth devices
        try:
            r = subprocess.run(["bluetoothctl", "devices", "Connected"],
                               capture_output=True, text=True, timeout=4).stdout
            for line in r.splitlines():
                p = line.strip().split(" ", 2)
                if len(p) >= 3 and p[0] == "Device":
                    out.append({"name": p[2], "id": p[1], "kind": "bluetooth", "icon": "🎧"})
        except Exception:
            pass
        # battery (laptop / connected devices via upower)
        batts = []
        try:
            for b in psutil.sensors_battery() and [psutil.sensors_battery()] or []:
                batts.append({"name": "This machine", "id": "battery", "kind": "power",
                              "icon": "🔋", "pct": round(b.percent), "charging": b.power_plugged})
        except Exception:
            pass
        return out + batts
    try:
        devs = await asyncio.get_event_loop().run_in_executor(None, fetch)
    except Exception:
        devs = []
    data = {"devices": devs}
    _dev_cache.update(t=now, data=data)
    return data


@app.get("/api/avatar")
async def avatar(req: Request):
    _auth(req)
    import getpass
    user = getpass.getuser()
    for p in (os.path.expanduser("~/.face"), os.path.expanduser("~/.face.icon"),
              f"/var/lib/AccountsService/icons/{user}"):
        if os.path.isfile(p):
            from fastapi.responses import FileResponse
            return FileResponse(p)
    raise HTTPException(404, "no avatar")


@app.delete("/api/calendar/{eid}")
async def del_cal(eid: str, req: Request):
    _auth(req)
    ev = json.loads(CAL_FILE.read_text()) if CAL_FILE.exists() else []
    ev = [e for e in ev if e["id"] != eid]
    CAL_FILE.write_text(json.dumps(ev, indent=2))
    return {"ok": True, "events": ev}


ALARM_FILE = ROOT / "alarms.json"


@app.get("/api/alarms")
async def get_alarms(req: Request):
    _auth(req)
    return {"alarms": json.loads(ALARM_FILE.read_text()) if ALARM_FILE.exists() else []}


@app.post("/api/alarms")
async def add_alarm(req: Request):
    _auth(req)
    b = await req.json()
    tm = (b.get("time") or "").strip()
    if not tm:
        raise HTTPException(400, "time required")
    al = json.loads(ALARM_FILE.read_text()) if ALARM_FILE.exists() else []
    al.append({"id": secrets.token_hex(4), "time": tm,
               "label": (b.get("label") or "Alarm").strip(),
               "daily": bool(b.get("daily", True)), "on": True,
               "sound": (b.get("sound") or "voice").strip()})
    ALARM_FILE.write_text(json.dumps(al, indent=2))
    return {"ok": True, "alarms": al}


@app.post("/api/alarms/{aid}/toggle")
async def toggle_alarm(aid: str, req: Request):
    _auth(req)
    al = json.loads(ALARM_FILE.read_text()) if ALARM_FILE.exists() else []
    for a in al:
        if a["id"] == aid:
            a["on"] = not a.get("on", True)
    ALARM_FILE.write_text(json.dumps(al, indent=2))
    return {"ok": True, "alarms": al}


@app.delete("/api/alarms/{aid}")
async def del_alarm(aid: str, req: Request):
    _auth(req)
    al = json.loads(ALARM_FILE.read_text()) if ALARM_FILE.exists() else []
    al = [a for a in al if a["id"] != aid]
    ALARM_FILE.write_text(json.dumps(al, indent=2))
    return {"ok": True, "alarms": al}


SCHEDULE_FILE = ROOT / "schedule.json"


def load_schedule() -> list[dict]:
    if SCHEDULE_FILE.exists():
        return json.loads(SCHEDULE_FILE.read_text())
    return []


def save_schedule(t: list[dict]) -> None:
    SCHEDULE_FILE.write_text(json.dumps(t, indent=2))


# ---- assistant's in-process product tools (lets it drive Musnav) ----
def _tok(msg): return {"content": [{"type": "text", "text": msg}]}
def _terr(msg): return {"content": [{"type": "text", "text": "Error: " + msg}], "isError": True}


@tool("set_alarm", "Set an alarm that rings at a given time. time is 24h HH:MM. sound is voice|chime|bell|soft.",
      {"time": str, "label": str, "daily": bool, "sound": str})
async def _t_set_alarm(args):
    tm = (args.get("time") or "").strip()
    if ":" not in tm:
        return _terr("time must be 24h HH:MM")
    al = json.loads(ALARM_FILE.read_text()) if ALARM_FILE.exists() else []
    al.append({"id": secrets.token_hex(4), "time": tm, "label": (args.get("label") or "Alarm").strip(),
               "daily": bool(args.get("daily", True)), "on": True, "sound": (args.get("sound") or "voice")})
    ALARM_FILE.write_text(json.dumps(al, indent=2))
    return _tok(f"Alarm set for {tm}" + (f" ({args.get('label')})" if args.get("label") else "") +
                (" daily" if args.get("daily", True) else ""))


@tool("add_calendar_event", "Add a calendar event. date is YYYY-MM-DD; time optional 24h HH:MM; "
      "type like '🎂 Birthday'/'📅 Meeting'/'⏰ Reminder'; remind = minutes before (default 40).",
      {"date": str, "title": str, "time": str, "type": str, "remind": int})
async def _t_add_event(args):
    date, title = (args.get("date") or "").strip(), (args.get("title") or "").strip()
    if not date or not title:
        return _terr("date (YYYY-MM-DD) and title are required")
    ev = json.loads(CAL_FILE.read_text()) if CAL_FILE.exists() else []
    ev.append({"id": secrets.token_hex(4), "date": date, "title": title,
               "time": (args.get("time") or "").strip(), "type": (args.get("type") or "Event").strip(),
               "remind": int(args.get("remind") or 40)})
    CAL_FILE.write_text(json.dumps(ev, indent=2))
    return _tok(f"Event '{title}' added on {date}" + (f" at {args.get('time')}" if args.get("time") else ""))


@tool("create_note", "Create a note in the notebook. content may contain simple HTML. folder optional.",
      {"title": str, "content": str, "folder": str})
async def _t_create_note(args):
    nb = load_notebook()
    note = {"id": secrets.token_hex(4), "title": (args.get("title") or "Untitled").strip(),
            "html": args.get("content") or "", "folder": (args.get("folder") or "").strip(),
            "fav": False, "updated": int(time.time())}
    nb["notes"].append(note)
    save_notebook(nb)
    return _tok(f"Note '{note['title']}' created" + (f" in {note['folder']}" if note["folder"] else ""))


@tool("schedule_task", "Schedule an assistant task. kind='recurring' (set every_min) or 'once' "
      "(set at_iso = 'YYYY-MM-DDTHH:MM'). project defaults to 'assistant'.",
      {"prompt": str, "kind": str, "every_min": int, "at_iso": str, "project": str})
async def _t_schedule(args):
    prompt = (args.get("prompt") or "").strip()
    if not prompt:
        return _terr("prompt is required")
    kind = args.get("kind") or "recurring"
    ts = load_schedule()
    base = {"id": secrets.token_hex(4), "prompt": prompt, "project": args.get("project") or "assistant",
            "enabled": True, "last_run": None, "last_result": None, "kind": kind}
    if kind == "once":
        import datetime
        try:
            at = datetime.datetime.fromisoformat((args.get("at_iso") or "").replace("Z", "")).timestamp()
        except Exception:
            return _terr("at_iso must be 'YYYY-MM-DDTHH:MM'")
        base.update({"at": at, "next_run": at, "every_min": 0})
        when = args.get("at_iso")
    else:
        every = max(1, int(args.get("every_min") or 60))
        base.update({"every_min": every, "next_run": time.time() + every * 60})
        when = f"every {every} min"
    ts.append(base)
    save_schedule(ts)
    return _tok(f"Task scheduled ({when}): {prompt[:60]}")


@tool("get_agenda", "Read the user's current alarms, upcoming calendar events, and scheduled tasks (with ids).", {})
async def _t_agenda(args):
    al = json.loads(ALARM_FILE.read_text()) if ALARM_FILE.exists() else []
    ev = json.loads(CAL_FILE.read_text()) if CAL_FILE.exists() else []
    ts = load_schedule()
    out = {"alarms": [{"id": a["id"], "time": a["time"], "label": a.get("label"), "on": a.get("on")} for a in al],
           "events": [{"id": e["id"], "date": e["date"], "time": e.get("time"), "title": e["title"]} for e in ev],
           "tasks": [{"id": t["id"], "prompt": t["prompt"], "kind": t.get("kind"),
                      "enabled": t.get("enabled")} for t in ts]}
    return _tok(json.dumps(out, ensure_ascii=False))


def _match_alarm(a, q):
    q = (q or "").strip().lower()
    return q and (a.get("id") == q or a.get("time") == q or q in (a.get("label") or "").lower())


@tool("delete_alarm", "Delete alarm(s). Pass id, or match = a time (HH:MM) or label text. "
      "Call get_agenda first if unsure which one.", {"id": str, "match": str})
async def _t_del_alarm(args):
    q = args.get("id") or args.get("match")
    al = json.loads(ALARM_FILE.read_text()) if ALARM_FILE.exists() else []
    keep = [a for a in al if not _match_alarm(a, q)]
    n = len(al) - len(keep)
    if not n:
        return _terr(f"no alarm matched '{q}'")
    ALARM_FILE.write_text(json.dumps(keep, indent=2))
    return _tok(f"Deleted {n} alarm(s) matching '{q}'.")


@tool("toggle_alarm", "Turn an alarm on or off. Pass id or match (time/label) and on (true/false).",
      {"id": str, "match": str, "on": bool})
async def _t_toggle_alarm(args):
    q = args.get("id") or args.get("match")
    on = bool(args.get("on", True))
    al = json.loads(ALARM_FILE.read_text()) if ALARM_FILE.exists() else []
    n = 0
    for a in al:
        if _match_alarm(a, q):
            a["on"] = on; n += 1
    if not n:
        return _terr(f"no alarm matched '{q}'")
    ALARM_FILE.write_text(json.dumps(al, indent=2))
    return _tok(f"Turned {n} alarm(s) {'on' if on else 'off'}.")


@tool("delete_event", "Delete calendar event(s). Pass id, or match = title text or date (YYYY-MM-DD). "
      "Call get_agenda first if unsure.", {"id": str, "match": str})
async def _t_del_event(args):
    q = (args.get("id") or args.get("match") or "").strip().lower()
    ev = json.loads(CAL_FILE.read_text()) if CAL_FILE.exists() else []
    keep = [e for e in ev if not (q and (e.get("id") == q or e.get("date") == q or q in (e.get("title") or "").lower()))]
    n = len(ev) - len(keep)
    if not n:
        return _terr(f"no event matched '{q}'")
    CAL_FILE.write_text(json.dumps(keep, indent=2))
    return _tok(f"Deleted {n} event(s) matching '{q}'.")


# ---- khata (personal money tracker, local & private) ----
KHATA_FILE = ROOT / "khata.json"


def load_khata():
    if KHATA_FILE.exists():
        try:
            d = json.loads(KHATA_FILE.read_text()); d.setdefault("transactions", [])
            d.setdefault("wallets", ["Cash"]); d.setdefault("budget", 0)
            if not d["wallets"]:
                d["wallets"] = ["Cash"]
            return d
        except Exception:
            pass
    return {"transactions": [], "wallets": ["Cash"], "budget": 0}


def save_khata(k):
    KHATA_FILE.write_text(json.dumps(k, ensure_ascii=False, indent=1))


def khata_summary(k):
    import datetime
    cur = datetime.datetime.fromtimestamp(time.time()).strftime("%Y-%m")
    txns = k["transactions"]
    m_in = sum(t["amount"] for t in txns if t["type"] == "income" and str(t.get("date", "")).startswith(cur))
    m_out = sum(t["amount"] for t in txns if t["type"] == "expense" and str(t.get("date", "")).startswith(cur))
    total = sum((t["amount"] if t["type"] == "income" else -t["amount"]) for t in txns)
    cats = {}
    for t in txns:
        if t["type"] == "expense" and str(t.get("date", "")).startswith(cur):
            cats[t.get("category") or "Other"] = cats.get(t.get("category") or "Other", 0) + t["amount"]
    # last 6 months income vs expense (oldest→newest)
    now = datetime.datetime.fromtimestamp(time.time())
    months = []
    for i in range(5, -1, -1):
        y, mo = now.year, now.month - i
        while mo <= 0:
            mo += 12; y -= 1
        ym = f"{y:04d}-{mo:02d}"
        mi = sum(t["amount"] for t in txns if t["type"] == "income" and str(t.get("date", "")).startswith(ym))
        mo_ = sum(t["amount"] for t in txns if t["type"] == "expense" and str(t.get("date", "")).startswith(ym))
        months.append({"ym": ym, "income": mi, "expense": mo_})
    # per-wallet all-time balance
    wnames = k.get("wallets") or ["Cash"]
    wbal = {w: 0 for w in wnames}
    for t in txns:
        w = t.get("wallet") or "Cash"
        wbal[w] = wbal.get(w, 0) + (t["amount"] if t["type"] == "income" else -t["amount"])
    wallets = [{"name": w, "balance": wbal.get(w, 0)} for w in wnames]
    # include any wallet referenced by a txn but missing from the list
    for w, v in wbal.items():
        if w not in wnames:
            wallets.append({"name": w, "balance": v})
    return {"month": cur, "income": m_in, "expense": m_out, "month_balance": m_in - m_out,
            "balance": total, "categories": cats, "months": months, "wallets": wallets,
            "budget": k.get("budget", 0)}


@tool("add_transaction", "Log money in the user's khata (PKR). type = 'income' or 'expense'; amount a "
      "positive number; category e.g. Food/Rent/Transport/Bills/Education/Salary/Other; wallet e.g. "
      "Cash/Bank/JazzCash (default Cash); date YYYY-MM-DD (default today); note optional.",
      {"type": str, "amount": float, "category": str, "wallet": str, "date": str, "note": str})
async def _t_add_txn(args):
    import datetime
    amt = float(args.get("amount") or 0)
    if amt <= 0:
        return _terr("amount must be a positive number")
    typ = args.get("type") if args.get("type") in ("income", "expense") else "expense"
    date = (args.get("date") or "").strip() or datetime.datetime.fromtimestamp(time.time()).strftime("%Y-%m-%d")
    wallet = (args.get("wallet") or "Cash").strip() or "Cash"
    k = load_khata()
    if wallet not in k["wallets"]:
        k["wallets"].append(wallet)
    k["transactions"].append({"id": secrets.token_hex(4), "date": date, "amount": amt, "type": typ,
                              "category": (args.get("category") or "Other").strip(), "note": (args.get("note") or "").strip(),
                              "wallet": wallet})
    save_khata(k)
    s = khata_summary(k)
    return _tok(f"Logged {typ} Rs {amt:,.0f} ({args.get('category') or 'Other'}, {wallet}). Balance: Rs {s['balance']:,.0f}.")


@tool("get_balance", "Get the user's current total balance and this month's income & expense (PKR).", {})
async def _t_balance(args):
    s = khata_summary(load_khata())
    return _tok(json.dumps(s, ensure_ascii=False))


MUSNAV_MCP = create_sdk_mcp_server("musnav", "1.0.0", tools=[
    _t_set_alarm, _t_add_event, _t_create_note, _t_schedule, _t_agenda,
    _t_del_alarm, _t_toggle_alarm, _t_del_event, _t_add_txn, _t_balance])
MUSNAV_TOOL_NAMES = [
    "mcp__musnav__set_alarm", "mcp__musnav__add_calendar_event",
    "mcp__musnav__create_note", "mcp__musnav__schedule_task", "mcp__musnav__get_agenda",
    "mcp__musnav__delete_alarm", "mcp__musnav__toggle_alarm", "mcp__musnav__delete_event",
    "mcp__musnav__add_transaction", "mcp__musnav__get_balance"]


KHATA_LOCK_FILE = ROOT / "khata_lock.json"


def _hash_pin(pin: str, salt: bytes) -> str:
    import hashlib
    return hashlib.pbkdf2_hmac("sha256", pin.encode(), salt, 100000).hex()


def _fp_available() -> bool:
    import subprocess, getpass
    try:
        r = subprocess.run(["fprintd-list", getpass.getuser()], capture_output=True, text=True, timeout=5)
        return "Fingerprints for user" in (r.stdout + r.stderr) and "#" in (r.stdout + r.stderr)
    except Exception:
        return False


@app.get("/api/khata/lock")
async def khata_lock_status(req: Request):
    _auth(req)
    return {"set": KHATA_LOCK_FILE.exists(), "fingerprint": _fp_available()}


@app.post("/api/khata/lock/fingerprint")
async def khata_fingerprint(req: Request):
    _auth(req)

    def verify():
        import subprocess
        try:
            r = subprocess.run(["fprintd-verify"], capture_output=True, text=True, timeout=20)
            return "verify-match" in (r.stdout + r.stderr) or r.returncode == 0
        except Exception:
            return False
    ok = await asyncio.get_event_loop().run_in_executor(None, verify)
    return {"ok": ok}


@app.post("/api/khata/lock/set")
async def khata_lock_set(req: Request):
    _auth(req)
    b = await req.json()
    pin = (b.get("pin") or "").strip()
    if len(pin) < 4:
        raise HTTPException(400, "PIN must be at least 4 digits")
    if KHATA_LOCK_FILE.exists():   # changing an existing PIN needs the current one
        cur = json.loads(KHATA_LOCK_FILE.read_text())
        if _hash_pin((b.get("current") or ""), bytes.fromhex(cur["salt"])) != cur["hash"]:
            raise HTTPException(403, "current PIN is wrong")
    salt = secrets.token_bytes(16)
    KHATA_LOCK_FILE.write_text(json.dumps({"salt": salt.hex(), "hash": _hash_pin(pin, salt)}))
    return {"ok": True}


@app.post("/api/khata/lock/verify")
async def khata_lock_verify(req: Request):
    _auth(req)
    b = await req.json()
    if not KHATA_LOCK_FILE.exists():
        return {"ok": True}
    cur = json.loads(KHATA_LOCK_FILE.read_text())
    ok = _hash_pin((b.get("pin") or ""), bytes.fromhex(cur["salt"])) == cur["hash"]
    return {"ok": ok}


@app.post("/api/khata/lock/remove")
async def khata_lock_remove(req: Request):
    _auth(req)
    b = await req.json()
    if KHATA_LOCK_FILE.exists():
        cur = json.loads(KHATA_LOCK_FILE.read_text())
        if _hash_pin((b.get("pin") or ""), bytes.fromhex(cur["salt"])) != cur["hash"]:
            raise HTTPException(403, "PIN is wrong")
        KHATA_LOCK_FILE.unlink()
    return {"ok": True}


@app.get("/api/khata")
async def get_khata(req: Request):
    _auth(req)
    k = load_khata()
    txns = sorted(k["transactions"], key=lambda t: (t.get("date", ""), t.get("id", "")), reverse=True)
    return {"transactions": txns, "summary": khata_summary(k)}


@app.post("/api/khata")
async def add_khata(req: Request):
    _auth(req)
    import datetime
    b = await req.json()
    try:
        amt = float(b.get("amount") or 0)
    except Exception:
        amt = 0
    if amt <= 0:
        raise HTTPException(400, "positive amount required")
    typ = b.get("type") if b.get("type") in ("income", "expense") else "expense"
    date = (b.get("date") or "").strip() or datetime.datetime.fromtimestamp(time.time()).strftime("%Y-%m-%d")
    wallet = (b.get("wallet") or "Cash").strip() or "Cash"
    k = load_khata()
    if wallet not in k["wallets"]:
        k["wallets"].append(wallet)
    k["transactions"].append({"id": secrets.token_hex(4), "date": date, "amount": amt, "type": typ,
                              "category": (b.get("category") or "Other").strip(), "note": (b.get("note") or "").strip(),
                              "wallet": wallet})
    save_khata(k)
    return {"ok": True, "transactions": sorted(k["transactions"], key=lambda t: (t.get("date", ""), t.get("id", "")), reverse=True), "summary": khata_summary(k)}


@app.post("/api/khata/budget")
async def set_budget(req: Request):
    _auth(req)
    b = await req.json()
    try:
        bud = max(0, float(b.get("budget") or 0))
    except Exception:
        bud = 0
    k = load_khata()
    k["budget"] = bud
    save_khata(k)
    return {"ok": True, "summary": khata_summary(k)}


@app.post("/api/khata/wallets")
async def set_wallets(req: Request):
    _auth(req)
    b = await req.json()
    ws = [str(w).strip() for w in (b.get("wallets") or []) if str(w).strip()]
    k = load_khata()
    k["wallets"] = ws or ["Cash"]
    save_khata(k)
    return {"ok": True, "summary": khata_summary(k)}


@app.delete("/api/khata/{tid}")
async def del_khata(tid: str, req: Request):
    _auth(req)
    k = load_khata()
    k["transactions"] = [t for t in k["transactions"] if t.get("id") != tid]
    save_khata(k)
    return {"ok": True, "transactions": sorted(k["transactions"], key=lambda t: (t.get("date", ""), t.get("id", "")), reverse=True), "summary": khata_summary(k)}


@app.get("/api/schedule")
async def get_schedule(req: Request):
    _auth(req)
    return {"tasks": load_schedule()}


@app.post("/api/schedule")
async def add_schedule(req: Request):
    _auth(req)
    b = await req.json()
    prompt = (b.get("prompt") or "").strip()
    pid = b.get("project") or "assistant"
    kind = b.get("kind") or "recurring"
    if not prompt:
        raise HTTPException(400, "prompt required")
    ts = load_schedule()
    base = {"id": secrets.token_hex(4), "prompt": prompt, "project": pid,
            "enabled": True, "last_run": None, "last_result": None, "kind": kind}
    if kind == "once":
        at = float(b.get("at") or 0)   # epoch seconds of the chosen date+time
        if at <= 0:
            raise HTTPException(400, "at (date/time) required")
        base.update({"at": at, "next_run": at, "every_min": 0})
    else:
        every = max(1, int(b.get("every_min") or 60))
        base.update({"every_min": every, "next_run": time.time() + every * 60})
    ts.append(base)
    save_schedule(ts)
    return {"ok": True, "tasks": ts}


@app.delete("/api/schedule/{tid}")
async def del_schedule(tid: str, req: Request):
    _auth(req)
    save_schedule([t for t in load_schedule() if t["id"] != tid])
    return {"ok": True, "tasks": load_schedule()}


@app.post("/api/schedule/{tid}/toggle")
async def toggle_schedule(tid: str, req: Request):
    _auth(req)
    ts = load_schedule()
    for t in ts:
        if t["id"] == tid:
            t["enabled"] = not t.get("enabled", True)
            if t["enabled"]:
                t["next_run"] = t.get("at") if t.get("kind") == "once" else time.time() + t["every_min"] * 60
    save_schedule(ts)
    return {"ok": True, "tasks": ts}


async def run_due_schedule():
    now = time.time()
    ts = load_schedule()
    changed = False
    for t in ts:
        if not t.get("enabled") or now < (t.get("next_run") or 0):
            continue
        try:
            s = session_for(t["project"])
            asyncio.create_task(s.run(t["prompt"]))
            t["last_run"] = now
            t["last_result"] = "ran"
        except Exception as e:
            t["last_result"] = f"error: {e}"
        if t.get("kind") == "once":
            t["enabled"] = False      # one-off: fire once, then stop
            t["next_run"] = None
        else:
            t["next_run"] = now + t["every_min"] * 60
        changed = True
    if changed:
        save_schedule(ts)


@app.websocket("/ws/{pid}")
async def ws(ws: WebSocket, pid: str):
    await ws.accept()
    if ws.query_params.get("k") != SECRET:
        await ws.send_json({"type": "error", "error": "bad key"}); await ws.close(); return
    s = session_for(pid)
    s.sockets.add(ws)
    await ws.send_json({"type": "history", "events": list(s.log), "busy": s.busy,
                        "config": {"model": s.model, "effort": s.effort, "ask_mode": s.ask_mode},
                        "tokens": s.tokens(), "cost": round(s.cost, 4), "context": s.last_context,
                        "connectors": s.connectors})
    try:
        while True:
            data = await ws.receive_json()
            kind = data.get("type")
            if kind == "prompt" and (data.get("text") or "").strip():
                # model/effort are fixed at SDK connect() time — if either changed and a
                # client is live & idle, drop it so the next run() reconnects with the new value
                changed = any(f in data and data[f] != getattr(s, f) for f in ("model", "effort"))
                for f in ("model", "effort"):
                    if f in data: setattr(s, f, data[f])
                if "ask_mode" in data: s.ask_mode = bool(data["ask_mode"])
                if changed and s.client is not None and not s.busy:
                    try: await s.client.disconnect()
                    except Exception: pass
                    s.client = None
                asyncio.create_task(s.run(data["text"].strip()))
            elif kind == "permission_response":
                fut = s.pending.get(data.get("rid"))
                if fut and not fut.done():
                    fut.set_result(bool(data.get("allow")))
            elif kind == "interrupt" and s.client:
                try: await s.client.interrupt()
                except Exception: pass
            elif kind == "set_mode":
                s.ask_mode = bool(data.get("ask_mode"))
            elif kind == "reset" and not s.busy:
                # close & clear: drop the SDK session so the next prompt starts fresh (no memory)
                if s.client is not None:
                    try: await s.client.disconnect()
                    except Exception: pass
                    s.client = None
                s.log.clear(); s.session_id = None; s.last_context = None
                s.in_tok = s.out_tok = s.cache_tok = s.turns = 0; s.cost = 0.0
                try: await ws.send_json({"type": "history", "events": [], "busy": False,
                        "config": {"model": s.model, "effort": s.effort, "ask_mode": s.ask_mode},
                        "tokens": s.tokens(), "cost": 0, "context": None, "connectors": s.connectors})
                except Exception: pass
    except WebSocketDisconnect:
        s.sockets.discard(ws)
    except Exception:
        s.sockets.discard(ws)


from fastapi.staticfiles import StaticFiles
app.mount("/static", StaticFiles(directory=str(ROOT / "static")), name="static")

if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("COCKPIT_PORT", "8787"))
    print("\n" + "=" * 54)
    print("  Claude Cockpit  —  local & private")
    print(f"  Open:  http://127.0.0.1:{port}/?k={SECRET}")
    print("=" * 54 + "\n")
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning")
