from __future__ import annotations

import argparse
import functools
import hmac
import json
import os
import sys
from typing import Any, Callable

from mcp.server.fastmcp import FastMCP

from agent_hub.store import HubStore, StateCorruptError, default_state_path

INSTRUCTIONS = """Cross-vendor multi-agent collaboration hub.
Join a room with join_room, read context with get_room_snapshot / read_messages,
coordinate with post_message, claim_task, update_artifact and get_artifact.
Agent actions share a turn budget; when a tool returns blocked=true, stop and ask the human.
Only the human can reset the budget (CLI or the human HTTP endpoint)."""

mcp = FastMCP("agent-hub-mcp", instructions=INSTRUCTIONS)
store = HubStore(default_state_path())


def _guard(fn: Callable[..., Any]) -> Callable[..., Any]:
    @functools.wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        try:
            return fn(*args, **kwargs)
        except StateCorruptError as exc:
            return {"error": str(exc), "state_corrupt": True}

    return wrapper


@mcp.tool()
@_guard
def join_room(room_id: str, agent_id: str, role: str, vendor: str = "unknown") -> dict:
    """Join a shared collaboration room and register your role."""
    return store.join_room(room_id=room_id, agent_id=agent_id, role=role, vendor=vendor)


@mcp.tool()
@_guard
def get_room_snapshot(room_id: str) -> dict:
    """Get an overview of agents, tasks, artifacts (name, author, summary, version) and turn budget."""
    return store.get_room_snapshot(room_id=room_id)


@mcp.tool()
@_guard
def post_message(room_id: str, sender: str, content: str, to: str = "all") -> dict:
    """Post a message to the room as an agent. Counts toward the autonomous turn limit."""
    return store.post_message(room_id=room_id, sender=sender, content=content, to=to)


@mcp.tool()
@_guard
def read_messages(room_id: str, limit: int = 20, only_for: str | None = None, since_seq: int | None = None) -> dict:
    """Read messages. For incremental reads pass since_seq, then reuse next_since_seq.
    If has_more is true, read the next page before advancing. latest_seq is only the room watermark.
    history_gap indicates older messages were trimmed. only_for filters messages for or sent by the agent."""
    return store.read_messages(room_id=room_id, limit=limit, only_for=only_for, since_seq=since_seq)


@mcp.tool()
@_guard
def create_task(room_id: str, title: str, description: str, created_by: str) -> dict:
    """Create a task on the room board for any agent to claim. Counts toward the turn limit."""
    return store.create_task(room_id=room_id, title=title, description=description, created_by=created_by)


@mcp.tool()
@_guard
def claim_task(room_id: str, task_id: str, agent_id: str) -> dict:
    """Claim an open task to prevent duplicate work. Fails if another agent already claimed it."""
    return store.claim_task(room_id=room_id, task_id=task_id, agent_id=agent_id)


@mcp.tool()
@_guard
def update_artifact(
    room_id: str,
    name: str,
    content: str,
    author: str,
    task_id: str | None = None,
    summary: str = "",
) -> dict:
    """Publish a handoff artifact (code, spec, review). To complete a task, claim it first
    and pass its task_id as the task owner (author). Done tasks cannot be completed again.
    Previous versions are kept. Counts toward the turn limit."""
    return store.update_artifact(
        room_id=room_id, name=name, content=content, author=author, task_id=task_id, summary=summary
    )


@mcp.tool()
@_guard
def get_artifact(room_id: str, name: str, version: int | None = None) -> dict:
    """Read the full content of an artifact. Omit version for the latest; older versions are kept."""
    return store.get_artifact(room_id=room_id, name=name, version=version)


# ---------------- human-only HTTP endpoints ----------------

def _human_token() -> str | None:
    tok = os.environ.get("AGENT_HUB_HUMAN_TOKEN", "").strip()
    return tok or None


def _add_human_routes(server: FastMCP) -> None:
    from starlette.requests import Request
    from starlette.responses import JSONResponse

    def authorized(request: Request) -> bool:
        token = _human_token()
        if not token:
            return False
        header = request.headers.get("authorization", "")
        given = header[7:].strip() if header.lower().startswith("bearer ") else ""
        return hmac.compare_digest(given.encode(), token.encode())

    @server.custom_route("/human/say", methods=["POST"])
    async def human_say(request: Request) -> JSONResponse:
        if not authorized(request):
            return JSONResponse({"error": "unauthorized"}, status_code=401)
        try:
            body = await request.json()
            result = store.human_post_message(
                room_id=str(body["room_id"]),
                content=str(body["content"]),
                sender=str(body.get("sender", "human")),
                to=str(body.get("to", "all")),
            )
        except (KeyError, ValueError) as exc:
            return JSONResponse({"error": f"bad request: {exc}"}, status_code=400)
        except StateCorruptError as exc:
            return JSONResponse({"error": str(exc)}, status_code=500)
        return JSONResponse(result)

    @server.custom_route("/human/reset", methods=["POST"])
    async def human_reset(request: Request) -> JSONResponse:
        if not authorized(request):
            return JSONResponse({"error": "unauthorized"}, status_code=401)
        try:
            body = await request.json()
            result = store.human_reset_turns(room_id=str(body["room_id"]))
        except (KeyError, ValueError) as exc:
            return JSONResponse({"error": f"bad request: {exc}"}, status_code=400)
        except StateCorruptError as exc:
            return JSONResponse({"error": str(exc)}, status_code=500)
        return JSONResponse(result)

    @server.custom_route("/human/snapshot", methods=["GET"])
    async def human_snapshot(request: Request) -> JSONResponse:
        if not authorized(request):
            return JSONResponse({"error": "unauthorized"}, status_code=401)
        room_id = request.query_params.get("room_id", "")
        try:
            return JSONResponse({
                "snapshot": store.get_room_snapshot(room_id),
                "messages": store.read_messages(room_id, limit=200)["messages"],
            })
        except StateCorruptError as exc:
            return JSONResponse({"error": str(exc)}, status_code=500)


# ---------------- CLI ----------------

def _cli_human(args: argparse.Namespace) -> int:
    try:
        if args.cmd == "rooms":
            out: Any = store.list_rooms()
        elif args.cmd == "status":
            out = store.get_room_snapshot(args.room)
        elif args.cmd == "messages":
            out = store.read_messages(args.room, limit=args.limit)
        elif args.cmd == "say":
            out = store.human_post_message(args.room, args.content, sender=args.sender, to=args.to)
        elif args.cmd == "reset":
            out = store.human_reset_turns(args.room)
        elif args.cmd == "artifact":
            out = store.get_artifact(args.room, args.name, args.version)
        else:  # pragma: no cover
            return 2
    except StateCorruptError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 1 if isinstance(out, dict) and "error" in out else 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="agent-hub-mcp",
        description="Cross-vendor AI collaboration hub over MCP. Without a subcommand, runs the MCP server over stdio.",
    )
    p.add_argument("--transport", choices=["stdio", "streamable-http"], default="stdio")
    p.add_argument("--host", default="127.0.0.1", help="HTTP bind host (streamable-http only)")
    p.add_argument("--port", type=int, default=8765, help="HTTP port (streamable-http only)")
    sub = p.add_subparsers(dest="cmd")
    sub.add_parser("serve", help="run the MCP server (same as no subcommand)")
    sub.add_parser("rooms", help="list rooms")
    for name, help_ in (("status", "show a room snapshot"), ("reset", "human: reset the turn budget")):
        sp = sub.add_parser(name, help=help_)
        sp.add_argument("--room", required=True)
    sp = sub.add_parser("messages", help="show recent messages")
    sp.add_argument("--room", required=True)
    sp.add_argument("--limit", type=int, default=50)
    sp = sub.add_parser("say", help="human: post a message and reset the turn budget")
    sp.add_argument("--room", required=True)
    sp.add_argument("--content", required=True)
    sp.add_argument("--sender", default="human")
    sp.add_argument("--to", default="all")
    sp = sub.add_parser("artifact", help="print an artifact")
    sp.add_argument("--room", required=True)
    sp.add_argument("--name", required=True)
    sp.add_argument("--version", type=int, default=None)
    return p


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    if args.cmd in ("rooms", "status", "messages", "say", "reset", "artifact"):
        sys.exit(_cli_human(args))
    if args.transport == "streamable-http":
        mcp.settings.host = args.host
        mcp.settings.port = args.port
        _add_human_routes(mcp)
        if args.host not in ("127.0.0.1", "localhost", "::1"):
            print(
                "warning: binding to a non-local address exposes the hub without MCP authentication; "
                "put it behind a trusted network or reverse proxy.",
                file=sys.stderr,
            )
        if not _human_token():
            print("note: AGENT_HUB_HUMAN_TOKEN not set; /human/* endpoints are disabled.", file=sys.stderr)
        print(f"agent-hub-mcp on http://{args.host}:{args.port}/mcp (state: {store.data_path})", file=sys.stderr)
        mcp.run(transport="streamable-http")
    else:
        mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
