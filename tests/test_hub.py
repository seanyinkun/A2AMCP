from __future__ import annotations

import json
import multiprocessing as mp
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import anyio
import httpx
import pytest

from agent_hub.store import HubStore, StateCorruptError

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def state(tmp_path: Path) -> Path:
    return tmp_path / "state.json"


# ---------- store level ----------

def test_two_store_instances_share_state(state: Path) -> None:
    a, b = HubStore(state), HubStore(state)
    a.join_room("r", "alice", "planner")
    b.join_room("r", "bob", "coder")
    a.post_message("r", "alice", "hello bob")
    msgs = b.read_messages("r")["messages"]
    assert [m["content"] for m in msgs] == ["hello bob"]
    assert set(b.get_room_snapshot("r")["agents"]) == {"alice", "bob"}


def _claim_worker(path: str, task_id: str, agent: str, q) -> None:
    q.put(HubStore(path).claim_task("r", task_id, agent))


TASK_ID = ""


def test_concurrent_claims_only_one_wins(state: Path) -> None:
    global TASK_ID
    s = HubStore(state)
    TASK_ID = s.create_task("r", "t", "d", "alice")["id"]
    ctx = mp.get_context("spawn")
    q = ctx.Queue()
    procs = [ctx.Process(target=_claim_worker, args=(str(state), TASK_ID, f"agent{i}", q)) for i in range(6)]
    for p in procs:
        p.start()
    results = [q.get(timeout=30) for _ in procs]
    for p in procs:
        p.join(10)
    wins = [r for r in results if "error" not in r]
    assert len(wins) == 1, results
    assert s.get_room_snapshot("r")["tasks"][0]["owner"] == wins[0]["owner"]


def _post_worker(path: str, agent: str, n: int) -> None:
    s = HubStore(path)
    for i in range(n):
        s.human_post_message("r", f"{agent}-{i}", sender=agent)  # human path skips the turn limit


def test_concurrent_writes_do_not_lose_messages(state: Path) -> None:
    ctx = mp.get_context("spawn")
    procs = [ctx.Process(target=_post_worker, args=(str(state), f"a{i}", 25)) for i in range(4)]
    for p in procs:
        p.start()
    for p in procs:
        p.join(60)
    msgs = HubStore(state).read_messages("r", limit=200)["messages"]
    assert len(msgs) == 100
    assert sorted(m["seq"] for m in msgs) == list(range(1, 101))


def test_corrupt_state_is_not_erased(state: Path) -> None:
    s = HubStore(state)
    s.join_room("r", "alice", "planner")
    broken = '{"rooms": {"r": '  # truncated
    state.write_text(broken, encoding="utf-8")
    with pytest.raises(StateCorruptError):
        s.post_message("r", "alice", "x")
    with pytest.raises(StateCorruptError):
        s.read_messages("r")
    assert state.read_text(encoding="utf-8") == broken
    assert state.with_name("state.json.corrupt").read_text(encoding="utf-8") == broken


@pytest.mark.parametrize("raw", [b"", b"  \n", b"\xff\xfe", b"{}", b'{"rooms":[]}', b'{"rooms":{"r":{"tasks":[]}}}'])
def test_existing_invalid_state_is_never_reset(state: Path, raw: bytes) -> None:
    state.write_bytes(raw)
    s = HubStore(state)
    with pytest.raises(StateCorruptError):
        s.post_message("r", "a", "must not overwrite")
    with pytest.raises(StateCorruptError):
        s.get_room_snapshot("r")
    assert state.read_bytes() == raw
    assert state.with_name("state.json.corrupt").read_bytes() == raw


def test_distinct_corrupt_states_preserve_distinct_backups(state: Path) -> None:
    s = HubStore(state)
    for raw in (b'{"rooms":', b"\xff"):
        state.write_bytes(raw)
        with pytest.raises(StateCorruptError):
            s.post_message("r", "a", "must not overwrite")
    assert state.with_name("state.json.corrupt").read_bytes() == b'{"rooms":'
    assert state.with_name("state.json.corrupt.1").read_bytes() == b"\xff"
    assert state.read_bytes() == b"\xff"


def test_only_claimed_task_owner_can_complete(state: Path) -> None:
    s = HubStore(state)
    tid = s.create_task("r", "spec", "write spec", "planner")["id"]
    before = state.read_bytes()
    assert "error" in s.update_artifact("r", "spec.md", "unclaimed", "bob", task_id=tid)
    assert state.read_bytes() == before
    s.claim_task("r", tid, "alice")
    before = state.read_bytes()
    assert "error" in s.update_artifact("r", "spec.md", "not yours", "bob", task_id=tid)
    assert state.read_bytes() == before
    assert s.update_artifact("r", "spec.md", "valid", "alice", task_id=tid)["version"] == 1
    before = state.read_bytes()
    assert "error" in s.update_artifact("r", "spec.md", "duplicate", "alice", task_id=tid)
    assert state.read_bytes() == before
    assert s.get_room_snapshot("r")["tasks"][0]["status"] == "done"
    assert s.get_artifact("r", "spec.md")["content"] == "valid"
    # A reviewer can still publish an independent review, without completing
    # someone else's task or revising the completed task summary.
    assert s.update_artifact("r", "review.md", "review", "bob")["version"] == 1


def test_artifact_handoff_versions_and_task_done(state: Path) -> None:
    s = HubStore(state)
    tid = s.create_task("r", "spec", "write spec", "alice")["id"]
    s.claim_task("r", tid, "bob")
    s.update_artifact("r", "spec.md", "v1 content", "bob", task_id=tid, summary="first")
    s.update_artifact("r", "spec.md", "v2 content", "carol")
    other = HubStore(state)
    latest = other.get_artifact("r", "spec.md")
    assert latest["content"] == "v2 content" and latest["version"] == 2
    assert latest["available_versions"] == [1, 2]
    assert other.get_artifact("r", "spec.md", version=1)["content"] == "v1 content"
    assert "error" in other.get_artifact("r", "missing")
    snap = other.get_room_snapshot("r")
    assert snap["tasks"][0]["status"] == "done"
    assert snap["artifacts"][0]["summary"] == "v2 content"


def test_turn_limit_applies_to_all_agent_writes(state: Path) -> None:
    s = HubStore(state)
    s.join_room("r", "a", "x")
    tid = s.create_task("r", "t", "d", "a")["id"]  # 1
    assert s.claim_task("r", tid, "a")["turns_since_human"] == 2
    assert s.update_artifact("r", "f", "c", "a")["turns_since_human"] == 3
    for i in range(9):
        assert not s.post_message("r", "a", f"m{i}")["blocked"]
    assert s.get_room_snapshot("r")["turns_since_human"] == 12
    for res in (
        s.post_message("r", "a", "too much"),
        s.create_task("r", "t2", "", "a"),
        s.update_artifact("r", "g", "c", "a"),
        s.claim_task("r", tid, "b"),
    ):
        assert res.get("blocked") is True, res
    # reads still work while paused
    assert s.read_messages("r")["paused"] is True
    # join does not consume or get blocked
    assert "error" not in s.join_room("r", "late", "reviewer")
    s.human_post_message("r", "approved, continue")
    assert s.post_message("r", "a", "continuing")["turns_since_human"] == 1
    for _ in range(11):
        s.post_message("r", "a", "x")
    assert s.post_message("r", "a", "x").get("blocked")
    s.human_reset_turns("r")
    assert not s.post_message("r", "a", "after reset").get("blocked")


def test_since_seq(state: Path) -> None:
    s = HubStore(state)
    for i in range(3):
        s.post_message("r", "a", str(i))
    r = s.read_messages("r", since_seq=1)
    assert [m["content"] for m in r["messages"]] == ["1", "2"]
    assert r["latest_seq"] == 3


def test_incremental_paging_tracks_continuation_not_room_watermark(state: Path) -> None:
    s = HubStore(state)
    for i in range(6):
        s.post_message("r", "a", str(i), to="b" if i % 2 == 0 else "c")
    cursor = 0
    got = []
    while True:
        page = s.read_messages("r", only_for="b", since_seq=cursor, limit=1)
        got.extend(m["seq"] for m in page["messages"])
        assert page["latest_seq"] == 6
        assert page["next_since_seq"] >= cursor
        cursor = page["next_since_seq"]
        if not page["has_more"]:
            break
    assert got == [1, 3, 5]
    assert cursor == 6
    assert not s.read_messages("r", only_for="b", since_seq=cursor)["messages"]
    s.post_message("r", "a", "new", to="b")
    assert [m["seq"] for m in s.read_messages("r", only_for="b", since_seq=cursor)["messages"]] == [7]


def test_incremental_paging_reports_trimmed_history(state: Path, monkeypatch) -> None:
    monkeypatch.setattr("agent_hub.store.MAX_MESSAGES_PER_ROOM", 3)
    s = HubStore(state)
    for i in range(5):
        s.post_message("r", "a", str(i))
    page = s.read_messages("r", since_seq=0, limit=1)
    assert page["history_gap"] is True and page["oldest_available_seq"] == 3
    assert page["next_since_seq"] == 3 and page["has_more"] is True
    page = s.read_messages("r", since_seq=3)
    assert page["history_gap"] is False and not page["has_more"]
    assert [m["seq"] for m in page["messages"]] == [4, 5]
    assert s.read_messages("missing", since_seq=0)["next_since_seq"] == 0


# ---------- MCP protocol level ----------

def _payload(result) -> object:
    if result.structuredContent is not None:
        sc = result.structuredContent
        return sc["result"] if isinstance(sc, dict) and set(sc) == {"result"} else sc
    return json.loads(result.content[0].text)


async def _stdio_two_clients(state: Path) -> None:
    from mcp import ClientSession
    from mcp.client.stdio import StdioServerParameters, stdio_client

    def params(cwd: Path) -> StdioServerParameters:
        env = dict(os.environ, AGENT_HUB_STATE=str(state))
        return StdioServerParameters(command=sys.executable, args=["-m", "agent_hub.server"], env=env, cwd=str(cwd))

    cwd_a, cwd_b = state.parent / "clientA", state.parent / "clientB"
    cwd_a.mkdir()
    cwd_b.mkdir()
    async with stdio_client(params(cwd_a)) as (r1, w1), stdio_client(params(cwd_b)) as (r2, w2):
        async with ClientSession(r1, w1) as a, ClientSession(r2, w2) as b:
            await a.initialize()
            await b.initialize()
            tools = {t.name for t in (await a.list_tools()).tools}
            assert {"join_room", "post_message", "read_messages", "get_artifact", "claim_task"} <= tools
            assert "is_human" not in json.dumps(
                [t.inputSchema for t in (await a.list_tools()).tools if t.name == "post_message"]
            )
            await a.call_tool("join_room", {"room_id": "demo", "agent_id": "claude", "role": "planner"})
            await b.call_tool("join_room", {"room_id": "demo", "agent_id": "gpt", "role": "coder"})
            await a.call_tool("post_message", {"room_id": "demo", "sender": "claude", "content": "hi from A", "to": "gpt"})
            seen = _payload(await b.call_tool("read_messages", {"room_id": "demo", "only_for": "gpt"}))
            assert [m["content"] for m in seen["messages"]] == ["hi from A"]
            await b.call_tool("post_message", {"room_id": "demo", "sender": "gpt", "content": "hi from B"})
            seen = _payload(await a.call_tool("read_messages", {"room_id": "demo", "since_seq": 1}))
            assert [m["content"] for m in seen["messages"]] == ["hi from B"]

            task = _payload(await a.call_tool("create_task", {"room_id": "demo", "title": "impl", "description": "", "created_by": "claude"}))
            c1 = _payload(await a.call_tool("claim_task", {"room_id": "demo", "task_id": task["id"], "agent_id": "claude"}))
            c2 = _payload(await b.call_tool("claim_task", {"room_id": "demo", "task_id": task["id"], "agent_id": "gpt"}))
            assert c1["owner"] == "claude" and "error" in c2 and "claude" in c2["error"]

            denied = _payload(await b.call_tool("update_artifact", {"room_id": "demo", "name": "design.md", "content": "not mine", "author": "gpt", "task_id": task["id"]}))
            assert "error" in denied
            page = _payload(await b.call_tool("read_messages", {"room_id": "demo", "since_seq": 0, "limit": 1}))
            assert page["has_more"] and page["latest_seq"] == 2 and page["next_since_seq"] == 1
            next_page = _payload(await b.call_tool("read_messages", {"room_id": "demo", "since_seq": page["next_since_seq"]}))
            assert [m["content"] for m in next_page["messages"]] == ["hi from B"]
            await a.call_tool("update_artifact", {"room_id": "demo", "name": "design.md", "content": "# Design\nfull text", "author": "claude", "task_id": task["id"]})
            art = _payload(await b.call_tool("get_artifact", {"room_id": "demo", "name": "design.md"}))
            assert art["content"] == "# Design\nfull text"

            blocked = None
            for i in range(20):
                res = _payload(await (a if i % 2 else b).call_tool("post_message", {"room_id": "demo", "sender": "x", "content": f"loop {i}"}))
                if res.get("blocked"):
                    blocked = i
                    break
            assert blocked is not None
            snap = _payload(await b.call_tool("get_room_snapshot", {"room_id": "demo"}))
            assert snap["paused"] is True and snap["turns_since_human"] == 12

            # human resets from the CLI (separate human-only path)
            env = dict(os.environ, AGENT_HUB_STATE=str(state))
            out = subprocess.run([sys.executable, "-m", "agent_hub.server", "reset", "--room", "demo"], env=env, capture_output=True, text=True)
            assert out.returncode == 0, out.stderr
            res = _payload(await a.call_tool("post_message", {"room_id": "demo", "sender": "claude", "content": "resumed"}))
            assert res["blocked"] is False

            # Exercise the MCP error guard, not just the underlying store.
            state.write_bytes(b"\xff")
            corrupt = _payload(await a.call_tool("post_message", {"room_id": "demo", "sender": "claude", "content": "do not overwrite"}))
            assert corrupt["state_corrupt"] is True
            assert state.read_bytes() == b"\xff"
            assert state.with_name("state.json.corrupt").read_bytes() == b"\xff"


def test_two_stdio_server_processes_share_room(state: Path) -> None:
    anyio.run(_stdio_two_clients, state)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def _http_two_clients(state: Path, port: int, token: str) -> None:
    from mcp import ClientSession
    from mcp.client.streamable_http import streamable_http_client

    url = f"http://127.0.0.1:{port}/mcp"
    async with streamable_http_client(url) as (r1, w1, _), streamable_http_client(url) as (r2, w2, _):
        async with ClientSession(r1, w1) as a, ClientSession(r2, w2) as b:
            await a.initialize()
            await b.initialize()
            await a.call_tool("join_room", {"room_id": "h", "agent_id": "one", "role": "r"})
            await b.call_tool("join_room", {"room_id": "h", "agent_id": "two", "role": "r"})
            await a.call_tool("post_message", {"room_id": "h", "sender": "one", "content": "hello over http"})
            seen = _payload(await b.call_tool("read_messages", {"room_id": "h"}))
            assert seen["messages"][-1]["content"] == "hello over http"
            snap = _payload(await a.call_tool("get_room_snapshot", {"room_id": "h"}))
            assert set(snap["agents"]) == {"one", "two"}
            for _ in range(12):
                await a.call_tool("post_message", {"room_id": "h", "sender": "one", "content": "x"})
            assert _payload(await b.call_tool("post_message", {"room_id": "h", "sender": "two", "content": "y"}))["blocked"]
            async with httpx.AsyncClient() as hc:
                bad = await hc.post(f"http://127.0.0.1:{port}/human/say", json={"room_id": "h", "content": "go"})
                assert bad.status_code == 401
                ok = await hc.post(
                    f"http://127.0.0.1:{port}/human/say",
                    json={"room_id": "h", "content": "approved"},
                    headers={"Authorization": f"Bearer {token}"},
                )
                assert ok.status_code == 200 and ok.json()["message"]["is_human"] is True
            res = _payload(await b.call_tool("post_message", {"room_id": "h", "sender": "two", "content": "after human"}))
            assert res["blocked"] is False and res["turns_since_human"] == 1


def test_streamable_http_shared_server(state: Path) -> None:
    port = _free_port()
    token = "test-human-token"
    env = dict(os.environ, AGENT_HUB_STATE=str(state), AGENT_HUB_HUMAN_TOKEN=token)
    proc = subprocess.Popen(
        [sys.executable, "-m", "agent_hub.server", "--transport", "streamable-http", "--port", str(port)],
        env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.time() + 20
        while True:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                    break
            except OSError:
                if time.time() > deadline or proc.poll() is not None:
                    raise RuntimeError("http server did not start")
                time.sleep(0.2)
        anyio.run(_http_two_clients, state, port, token)
    finally:
        proc.terminate()
        proc.wait(10)
