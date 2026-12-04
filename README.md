# Musnav AI

A local desktop cockpit for LLM coding agents. Musnav runs several Claude Code
sessions side by side, one per project, and streams their reasoning, tool calls
and results live in one window.

It drives the [Claude Agent SDK](https://docs.claude.com/en/api/agent-sdk/overview)
through your already-logged-in `claude` CLI, so it needs no API key and all
sessions stay on your machine.

## Features

- **Project tabs.** Each project is its own persistent agent session in its own folder.
- **Live activity feed.** Text, tool calls, tool results and sub-agent activity
  stream over a local WebSocket.
- **Per-turn controls.** Choose model, reasoning effort and permission mode
  (ask before acting, or auto-approve read-only tools).
- **Assistant with MCP tools.** A built-in assistant controls the app itself
  (alarms, calendar, notes, scheduled tasks) through an in-process MCP server.
- **Dashboard.** Token use and cost per project, CPU, memory and disk.
- **Desktop shell.** GTK3 + WebKit2 window; web apps open inside the app.
- **Extras.** Notes, calendar, alarms, scheduled tasks, a PIN-locked personal
  ledger, prayer times and Quran recitation (text and audio from alquran.cloud).

## Security

- The server binds to **127.0.0.1 only**.
- Every request needs a **per-launch secret key**; requests without it get 401.
- The permission mode decides whether the agent must ask before running a tool.
- Personal data (projects, notes, ledger, alarms, inbox cache) is stored in local
  JSON files that are git-ignored. The ledger PIN is stored as a salted hash.

## Requirements

- Linux (desktop shell uses GTK3 + WebKit2; the browser mode works anywhere Python runs)
- Python 3.10+
- Claude Code CLI, logged in (`claude login`)
- For the desktop shell: `gir1.2-webkit2-4.1` (or 4.0) and `python3-gi`

## Run

```bash
cp projects.example.json projects.json   # optional: edit the project paths
./install.sh        # one-time: adds an app icon to your launcher
./run-desktop.sh    # native desktop window
```

Browser only:

```bash
./run.sh            # prints http://127.0.0.1:8787/?k=<secret>
```

Optional environment variables:

| Variable | Purpose |
|---|---|
| `COCKPIT_SECRET`, `COCKPIT_PORT` | Fixed key and port instead of random ones |
| `MUSNAV_OWNER_NAME` | Name the assistant uses for you |
| `COCKPIT_LAT`, `COCKPIT_LON`, `COCKPIT_CITY` | Location for the weather widget |

Prayer-time coordinates are set at the top of the prayer section in
`static/index.html` (`LAT`, `LNG`, `TZ`).

Optional local assets (voices, speech model, adhan audio) go in `~/.musnav_ai/`.

## Architecture

```
GTK/WebKit2 window  ──►  FastAPI (127.0.0.1, secret key)  ──►  Claude Agent SDK  ──►  claude CLI
   static/index.html        server.py: REST + WebSocket          one session per project
                            in-process MCP server (app tools)
```

## Licence

Add a licence of your choice before publishing (for example MIT).
