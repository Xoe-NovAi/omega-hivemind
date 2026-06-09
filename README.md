# ⬡ Omega Hivemind — Cross-Platform MCP Coordination Server

A lightweight, standalone MCP server for **cross-platform CLI agent coordination**.
Designed as the coordination fabric between OpenCode, Cline, Gemini CLI,
Antigravity IDE, and any other MCP-compatible agent.

**Zero dependencies on the Omega Engine.** Pure Python, single-file server.

## Quick Start

```bash
pip install mcp uvicorn starlette pyyaml
python server.py
```

Server starts on `http://127.0.0.1:8765` with dual transport:
- **SSE**: `GET /sse` (for OpenCode, Cline, etc.)
- **Streamable HTTP**: `POST /mcp` (for Antigravity, VS Code forks)

## Configuration

| Env Var | Default | Description |
|---------|---------|-------------|
| `OMEGA_MCP_HOST` | `127.0.0.1` | Bind address |
| `OMEGA_MCP_PORT` | `8765` | HTTP port |
| `OMEGA_MCP_TRANSPORT` | `sse` | Transport type |
| `LISTEN_FDS` | — | Systemd socket activation |

## MCP Tools

### Awareness & Heartbeat
- `hivemind_get_awareness` — List all active agents
- `hivemind_post_context` — Submit context snapshot
- `hivemind_heartbeat` — Signal presence
- `hivemind_extended_checkin` — Register long-running session
- `hivemind_extended_checkout` — Revert to default TTL

### Session History
- `hivemind_get_continuation` — Get latest note for a CLI
- `hivemind_list_sessions` — List recent snapshots
- `hivemind_get_session` — Get session by ID

### Handoff Queue
- `hivemind_submit_handoff` — Queue a handoff packet
- `hivemind_accept_handoff` — Accept → move to active
- `hivemind_complete_handoff` — Complete → archive

### Health
- `hivemind_health` — Server status + awareness count

## Client Configuration

### Antigravity IDE / VS Code Forks (`mcp_config.json`)
```json
{
  "mcpServers": {
    "omega-hivemind": {
      "serverURL": "http://127.0.0.1:8765/mcp"
    }
  }
}
```

### OpenCode / Cline (stdio)
```json
{
  "mcpServers": {
    "omega-hivemind": {
      "command": "python",
      "args": ["/path/to/omega-hivemind/server.py"]
    }
  }
}
```

## Data Storage

Session snapshots are persisted to `data/hall_of_records/` as JSON files.
Handoff packets go in `data/handoffs/{pending,active,completed}/`.

## License

MIT
