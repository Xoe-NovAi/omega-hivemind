#!/usr/bin/env python3
"""Omega Hivemind — Standalone Cross-Platform MCP Coordination Server.

AP: AP-HIVEMIND-STANDALONE-v1.0.0
⬡ OMEGA ⬡ HIVEMIND ⬡ v1.0.0 ⬡ standalone

A zero-dependency-on-Omega-Engine MCP server for cross-platform CLI agent
coordination. Designed for OpenCode, Cline, Gemini CLI, Antigravity IDE
and any other MCP-compatible agent.

Transport: SSE (GET /sse) + Streamable HTTP (POST /mcp)
Protocol: Standard MCP 2024-11-05

Usage:
    pip install mcp uvicorn starlette pyyaml
    python server.py

    # Or via systemd socket:
    OMEGA_MCP_TRANSPORT=sse OMEGA_MCP_PORT=8765 python server.py
"""

import os
import sys
import json
import logging
import uuid
import contextlib
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import anyio
import yaml
from mcp.server.fastmcp import FastMCP
from starlette.applications import Starlette
from starlette.routing import Mount, Route
from starlette.responses import Response, JSONResponse
from starlette.requests import Request
from mcp.server.sse import SseServerTransport
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
from mcp.server.fastmcp.server import StreamableHTTPASGIApp

# ── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("hivemind")

# ── Constants ────────────────────────────────────────────────────────────────
HERE = Path(__file__).resolve().parent
DEFAULT_COLD_STORE = HERE / "data" / "hall_of_records"
HEARTBEAT_TTL = 2700  # 45 minutes — matches documented cross-session spec
EXTENDED_TTL_DEFAULT = 10800  # 3 hours

# ── FastMCP Instance ─────────────────────────────────────────────────────────
mcp = FastMCP("Omega Hivemind")

# ── In-Memory State ──────────────────────────────────────────────────────────
_hot_store: Dict[str, Dict[str, Any]] = {}
_awareness: Dict[str, Dict[str, Any]] = {}
_extended_sessions: Dict[str, float] = {}  # cli -> expiry timestamp
_hot_store_lock = anyio.Lock()
_extended_sessions_lock = anyio.Lock()


class _AsyncThreadLock:
    """Cross-event-loop-safe lock via threading.Lock + anyio bridge.
    
    [id-soft: quake3-1999] netchan pattern — thread-safe shared state
    across event loops without coroutine corruption.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()

    async def __aenter__(self) -> None:
        await anyio.to_thread.run_sync(self._lock.acquire)

    async def __aexit__(self, *args: Any) -> None:
        self._lock.release()


_awareness_lock = _AsyncThreadLock()

# ── Cold-Store Helpers ───────────────────────────────────────────────────────


def _ensure_cold_store(path: Path = DEFAULT_COLD_STORE) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    return path


def _session_path(cli: str, session_id: str) -> Path:
    safe_cli = cli.replace("/", "_").replace(" ", "_")
    safe_sid = session_id.replace("/", "_").replace(" ", "_")
    return _ensure_cold_store() / safe_cli / f"{safe_sid}.json"


def _latest_path() -> Path:
    return _ensure_cold_store() / "latest.yaml"


# ── Background Pruning ───────────────────────────────────────────────────────


async def _prune_awareness_background() -> None:
    """Daemon task: prune stale awareness entries every 60s."""
    while True:
        await anyio.sleep(60)
        now = time.time()
        pruned = 0
        async with _awareness_lock, _extended_sessions_lock:
            for cli in list(_awareness.keys()):
                ttl = _extended_sessions.get(cli, HEARTBEAT_TTL)
                last_seen = datetime.fromisoformat(
                    _awareness[cli].get("last_seen", "1970-01-01T00:00:00")
                ).timestamp()
                if now - last_seen > ttl:
                    del _awareness[cli]
                    _extended_sessions.pop(cli, None)
                    pruned += 1
        if pruned:
            logger.info(f"Pruned {pruned} stale awareness entries")


# ── Health ───────────────────────────────────────────────────────────────────


@mcp.tool()
async def hivemind_get_awareness() -> str:
    """Get real-time awareness of all active CLI agents."""
    async with _awareness_lock:
        awareness = dict(_awareness)
    return json.dumps(
        [
            {
                "cli": snap.get("cli", cli),
                "model": snap.get("model", "unknown"),
                "task_current": snap.get("task_current", ""),
                "last_seen": snap.get("last_seen", ""),
            }
            for cli, snap in awareness.items()
        ],
        indent=2,
    )


@mcp.tool()
async def hivemind_post_context(
    cli: str,
    model: str,
    task_current: str,
    focus_chain: List[str],
    decisions: List[Dict[str, str]],
    continuation: str,
    session_id: Optional[str] = None,
    intent: Optional[str] = None,
    suggested_model: Optional[str] = None,
) -> str:
    """Submit a context snapshot from any CLI to the Hivemind."""
    sid = session_id or f"ses_{uuid.uuid4().hex[:12]}"
    snapshot = {
        "cli": cli,
        "model": model,
        "task_current": task_current,
        "focus_chain": focus_chain,
        "decisions": decisions,
        "continuation": continuation,
        "session_id": sid,
        "intent": intent or "status",
        "suggested_model": suggested_model,
        "last_seen": datetime.now(timezone.utc).isoformat(),
    }
    async with _hot_store_lock:
        _hot_store[sid] = snapshot
    async with _awareness_lock:
        _awareness[cli] = snapshot

    # Cold-store persistence
    try:
        path = _session_path(cli, sid)
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "w") as f:
            json.dump(snapshot, f, default=str)
        with open(_latest_path(), "w") as f:
            yaml.dump({sid: snapshot}, f, default_flow_style=False)
    except Exception as e:
        logger.warning(f"Cold-store write failed: {e}")

    return json.dumps({"status": "accepted", "session_id": sid})


@mcp.tool()
async def hivemind_heartbeat(cli: str) -> str:
    """Signal presence to avoid being pruned as stale."""
    now = datetime.now(timezone.utc).isoformat()
    async with _awareness_lock:
        if cli in _awareness:
            _awareness[cli]["last_seen"] = now
        else:
            _awareness[cli] = {
                "cli": cli,
                "model": "unknown",
                "task_current": "heartbeat-only",
                "last_seen": now,
            }
    return json.dumps({"status": "alive", "cli": cli, "last_seen": now})


@mcp.tool()
async def hivemind_extended_checkin(
    cli: str,
    reason: str = "Extended Hivemind session",
    ttl_seconds: int = EXTENDED_TTL_DEFAULT,
) -> str:
    """Register an extended heartbeat with custom safety TTL."""
    ttl = min(ttl_seconds, 86400)  # max 24h
    expiry = time.time() + ttl
    async with _extended_sessions_lock:
        _extended_sessions[cli] = ttl

    # Also update awareness with heartbeat
    now = datetime.now(timezone.utc).isoformat()
    async with _awareness_lock:
        if cli in _awareness:
            _awareness[cli]["last_seen"] = now
        else:
            _awareness[cli] = {
                "cli": cli,
                "model": "unknown",
                "task_current": "extended-session",
                "last_seen": now,
            }

    return json.dumps({
        "status": "extended",
        "cli": cli,
        "ttl_seconds": ttl,
        "expires_at": datetime.fromtimestamp(expiry, tz=timezone.utc).isoformat(),
    })


@mcp.tool()
async def hivemind_extended_checkout(cli: str) -> str:
    """Cancel an extended-session check-in (revert to HEARTBEAT_TTL)."""
    async with _extended_sessions_lock:
        _extended_sessions.pop(cli, None)
    return json.dumps({"status": "reverted", "cli": cli, "ttl": HEARTBEAT_TTL})


@mcp.tool()
async def hivemind_get_continuation(cli: str) -> str:
    """Get the latest continuation note for a specific CLI."""
    async with _awareness_lock:
        if cli in _awareness:
            cont = _awareness[cli].get("continuation", "")
            return json.dumps({"cli": cli, "continuation": cont})

    # Cold-store fallback
    try:
        latest_path = _latest_path()
        if latest_path.exists():
            with open(latest_path) as f:
                data = yaml.safe_load(f) or {}
            for sid, snap in reversed(list(data.items())):
                if snap.get("cli") == cli:
                    return json.dumps({"cli": cli, "continuation": snap.get("continuation", "")})
    except Exception:
        pass

    return json.dumps({"cli": cli, "continuation": ""})


@mcp.tool()
async def hivemind_list_sessions(cli: Optional[str] = None, limit: int = 10) -> str:
    """List recent session snapshots."""
    async with _hot_store_lock:
        sessions = list(_hot_store.values())
    if cli:
        sessions = [s for s in sessions if s.get("cli") == cli]
    sessions = sorted(sessions, key=lambda s: s.get("last_seen", ""), reverse=True)[:limit]
    return json.dumps(
        [{"session_id": s.get("session_id", ""), "cli": s.get("cli", ""),
          "task_current": s.get("task_current", ""), "last_seen": s.get("last_seen", "")}
         for s in sessions],
        indent=2,
    )


@mcp.tool()
async def hivemind_get_session(session_id: str) -> str:
    """Retrieve a session snapshot by ID."""
    async with _hot_store_lock:
        if session_id in _hot_store:
            return json.dumps(_hot_store[session_id], indent=2, default=str)
    # Cold-store fallback
    try:
        for path in _ensure_cold_store().rglob(f"{session_id}.json"):
            with open(path) as f:
                return json.dumps(json.load(f), indent=2, default=str)
    except Exception:
        pass
    return json.dumps({"error": "session not found", "session_id": session_id})


@mcp.tool()
async def hivemind_submit_handoff(
    target_cli: str,
    source_cli: str,
    task: str,
    context: str = "",
    priority: int = 0,
) -> str:
    """Submit a handoff packet to the queue."""
    packet_id = f"h_{uuid.uuid4().hex[:12]}"
    packet = {
        "packet_id": packet_id,
        "target_cli": target_cli,
        "source_cli": source_cli,
        "task": task,
        "context": context,
        "priority": priority,
        "status": "pending",
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    handoff_dir = _ensure_cold_store() / ".." / "handoffs"
    handoff_dir = handoff_dir.resolve()
    handoff_dir.mkdir(parents=True, exist_ok=True)
    pending_dir = handoff_dir / "pending"
    pending_dir.mkdir(exist_ok=True)
    path = pending_dir / f"{packet_id}.json"
    with open(path, "w") as f:
        json.dump(packet, f, default=str)
    return json.dumps({"status": "queued", "packet_id": packet_id})


@mcp.tool()
async def hivemind_accept_handoff(packet_id: str, accepting_cli: str) -> str:
    """Accept a handoff packet (moves pending -> active)."""
    handoff_dir = _ensure_cold_store().parent / "handoffs"
    pending_dir = handoff_dir / "pending"
    active_dir = handoff_dir / "active"
    active_dir.mkdir(exist_ok=True)
    path = pending_dir / f"{packet_id}.json"
    if not path.exists():
        return json.dumps({"error": "packet not found", "packet_id": packet_id})
    try:
        with open(path) as f:
            packet = json.load(f)
        packet["status"] = "active"
        packet["accepted_by"] = accepting_cli
        packet["accepted_at"] = datetime.now(timezone.utc).isoformat()
        new_path = active_dir / f"{packet_id}.json"
        with open(new_path, "w") as f:
            json.dump(packet, f, default=str)
        path.unlink()
        return json.dumps({"status": "accepted", "packet_id": packet_id})
    except Exception as e:
        return json.dumps({"error": str(e), "packet_id": packet_id})


@mcp.tool()
async def hivemind_complete_handoff(packet_id: str, result: str = "") -> str:
    """Complete a handoff packet (moves active -> completed)."""
    handoff_dir = _ensure_cold_store().parent / "handoffs"
    active_dir = handoff_dir / "active"
    completed_dir = handoff_dir / "completed"
    completed_dir.mkdir(exist_ok=True)
    path = active_dir / f"{packet_id}.json"
    if not path.exists():
        return json.dumps({"error": "active packet not found", "packet_id": packet_id})
    try:
        with open(path) as f:
            packet = json.load(f)
        packet["status"] = "completed"
        packet["result"] = result
        packet["completed_at"] = datetime.now(timezone.utc).isoformat()
        new_path = completed_dir / f"{packet_id}.json"
        with open(new_path, "w") as f:
            json.dump(packet, f, default=str)
        path.unlink()
        return json.dumps({"status": "completed", "packet_id": packet_id})
    except Exception as e:
        return json.dumps({"error": str(e), "packet_id": packet_id})


# ── Health Check Tool ────────────────────────────────────────────────────────


@mcp.tool()
async def hivemind_health() -> str:
    """Health check — returns server status and awareness count."""
    async with _awareness_lock:
        count = len(_awareness)
    return json.dumps({
        "status": "healthy",
        "version": "1.0.0",
        "awareness_count": count,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    })


# ── Custom HTTP Routes ───────────────────────────────────────────────────────


async def _health(request: Request) -> JSONResponse:
    return JSONResponse({
        "status": "healthy",
        "version": "1.0.0",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    })


hub_routes = [
    Route("/health", _health),
]


# ── Server Runtime ───────────────────────────────────────────────────────────


def _build_app() -> Starlette:
    """Build a Starlette app with SSE + Streamable HTTP + health."""
    sse = SseServerTransport(
        mcp.settings.message_path,
        security_settings=mcp.settings.transport_security,
    )

    async def handle_sse(request: Request) -> Response:
        async with sse.connect_sse(
            request.scope, request.receive, request._send,
        ) as streams:
            await mcp._mcp_server.run(
                streams[0], streams[1],
                mcp._mcp_server.create_initialization_options(),
                stateless=True,
            )
        return Response()

    sse_routes = [
        Route(mcp.settings.sse_path, endpoint=handle_sse, methods=["GET"]),
        Mount(mcp.settings.message_path, app=sse.handle_post_message),
    ]

    # Streamable HTTP transport
    streamable_mgr = StreamableHTTPSessionManager(
        app=mcp._mcp_server,
        json_response=mcp.settings.json_response,
        stateless=True,
        security_settings=mcp.settings.transport_security,
    )
    streamable_app = StreamableHTTPASGIApp(streamable_mgr)

    streamable_routes = [
        Route(mcp.settings.streamable_http_path, endpoint=streamable_app),
    ]

    all_routes = sse_routes + streamable_routes + hub_routes

    @contextlib.asynccontextmanager
    async def lifespan(app):
        async with streamable_mgr.run():
            yield

    return Starlette(routes=all_routes, debug=mcp.settings.debug, lifespan=lifespan)


def main() -> None:
    """Start the Hivemind MCP server."""
    transport = os.getenv("OMEGA_MCP_TRANSPORT", "sse").lower()
    host = os.getenv("OMEGA_MCP_HOST", "127.0.0.1")
    port_str = os.getenv("OMEGA_MCP_PORT", "8765")
    port = int(port_str)

    # Start background pruning
    bg_thread = threading.Thread(
        target=lambda: anyio.run(_prune_awareness_background),
        daemon=True,
    )
    bg_thread.start()

    # Detect systemd socket activation
    listen_fds = os.getenv("LISTEN_FDS")
    if listen_fds and int(listen_fds) > 0:
        logger.info(f"Systemd socket activation detected (FDs: {listen_fds})")
        import uvicorn
        app = _build_app()
        config = uvicorn.Config(app, fd=3, log_level="info")
        server = uvicorn.Server(config)
        anyio.run(server.serve)
        return

    logger.info(f"Starting Omega Hivemind on {transport}://{host}:{port}")
    import uvicorn
    app = _build_app()
    config = uvicorn.Config(app, host=host, port=port, log_level="info")
    server = uvicorn.Server(config)
    anyio.run(server.serve)


if __name__ == "__main__":
    main()
