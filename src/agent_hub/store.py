from __future__ import annotations

import copy
import json
import os
import tempfile
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Iterator

try:  # POSIX
    import fcntl
except ImportError:  # pragma: no cover - Windows
    fcntl = None  # type: ignore[assignment]
    import msvcrt  # type: ignore[import-not-found]

MAX_MESSAGES_PER_ROOM = 1000
MAX_ARTIFACT_VERSIONS = 20
MAX_CONTENT_CHARS = 200_000
DEFAULT_MAX_TURNS = 12


class StateCorruptError(RuntimeError):
    """Raised when the state file exists but cannot be parsed. The file is never overwritten."""


def default_state_path() -> Path:
    """AGENT_HUB_STATE, or ~/.agent-hub/state.json.

    An absolute default matters: each MCP client starts the stdio server with its
    own working directory, so a relative default would give every client a
    different file.
    """
    env = os.environ.get("AGENT_HUB_STATE")
    if env:
        return Path(env).expanduser().resolve()
    return (Path.home() / ".agent-hub" / "state.json").resolve()


def _new_room() -> dict[str, Any]:
    return {
        "agents": {},
        "messages": [],
        "tasks": {},
        "artifacts": {},
        "max_turns_per_cycle": DEFAULT_MAX_TURNS,
        "turns_since_human": 0,
        "next_seq": 1,
    }


class HubStore:
    """JSON-backed store shared by several server processes.

    Every operation takes an exclusive lock on `<state>.lock`, reloads the file,
    applies the change and writes it back atomically (temp file + os.replace).
    Nothing is cached between operations, so separate processes always see each
    other's latest writes.
    """

    def __init__(self, data_path: str | Path | None = None) -> None:
        self.data_path = Path(data_path).expanduser().resolve() if data_path else default_state_path()
        self.lock_path = self.data_path.with_name(self.data_path.name + ".lock")

    # ---------- locking / persistence ----------

    @contextmanager
    def _locked(self) -> Iterator[None]:
        self.data_path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.lock_path, "a+b") as fh:
            if fcntl is not None:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            else:  # pragma: no cover - Windows
                fh.seek(0)
                while True:
                    try:
                        msvcrt.locking(fh.fileno(), msvcrt.LK_LOCK, 1)
                        break
                    except OSError:
                        time.sleep(0.05)
            try:
                yield
            finally:
                if fcntl is not None:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
                else:  # pragma: no cover - Windows
                    fh.seek(0)
                    msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)

    def _load(self) -> dict[str, Any]:
        if not self.data_path.exists():
            return {"rooms": {}}
        raw = self.data_path.read_bytes()
        try:
            # An existing empty file is not a fresh store. Never silently reset it.
            state = json.loads(raw.decode("utf-8"))
            if not isinstance(state, dict) or not isinstance(state.get("rooms"), dict):
                raise ValueError("expected a JSON object containing a rooms object")
            for room_id, room in state["rooms"].items():
                if not isinstance(room, dict):
                    raise ValueError(f"room {room_id!r} is not an object")
                # Missing fields may come from older versions and are initialized
                # by _room; refuse malformed fields rather than overwriting them.
                for key, expected in (("agents", dict), ("messages", list),
                                      ("tasks", dict), ("artifacts", dict)):
                    if key in room and not isinstance(room[key], expected):
                        raise ValueError(f"room {room_id!r}: {key} has an unexpected type")
        except (ValueError, UnicodeDecodeError) as exc:
            try:
                backup = self._preserve_corrupt(raw)
                detail = f"A byte-for-byte copy is at {backup}."
            except OSError as backup_exc:
                detail = f"Could not create a backup: {backup_exc}."
            raise StateCorruptError(
                f"State file {self.data_path} is corrupt ({exc}). "
                f"It was left untouched; fix it or move it away manually. {detail}"
            ) from exc
        return state

    def _preserve_corrupt(self, raw: bytes) -> Path:
        # The state lock is held. Preserve earlier distinct corruptions too.
        base = self.data_path.with_name(self.data_path.name + ".corrupt")
        backup = base
        i = 0
        while True:
            try:
                with backup.open("xb") as f:
                    f.write(raw)
                    f.flush()
                    os.fsync(f.fileno())
                return backup
            except FileExistsError:
                if backup.read_bytes() == raw:
                    return backup
                i += 1
                backup = base.with_name(f"{base.name}.{i}")

    def _save(self, state: dict[str, Any]) -> None:
        fd, tmp = tempfile.mkstemp(prefix=self.data_path.name + ".", suffix=".tmp", dir=self.data_path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(state, f, ensure_ascii=False, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.data_path)
        except BaseException:
            if os.path.exists(tmp):
                os.unlink(tmp)
            raise

    def _read(self, fn: Callable[[dict[str, Any]], Any]) -> Any:
        with self._locked():
            return fn(self._load())

    def _write(self, fn: Callable[[dict[str, Any]], tuple[Any, bool]]) -> Any:
        """fn returns (result, changed)."""
        with self._locked():
            state = self._load()
            result, changed = fn(state)
            if changed:
                self._save(state)
            return result

    # ---------- helpers ----------

    @staticmethod
    def _room(state: dict[str, Any], room_id: str, create: bool = True) -> dict[str, Any] | None:
        rooms = state["rooms"]
        if room_id not in rooms:
            if not create:
                return None
            rooms[room_id] = _new_room()
        room = rooms[room_id]
        for k, v in _new_room().items():
            room.setdefault(k, copy.deepcopy(v))
        return room

    @staticmethod
    def _check_text(name: str, value: str, allow_empty: bool = False) -> str | None:
        if not isinstance(value, str) or (not allow_empty and not value.strip()):
            return f"{name} must be a non-empty string"
        if len(value) > MAX_CONTENT_CHARS:
            return f"{name} is too long ({len(value)} chars, max {MAX_CONTENT_CHARS})"
        return None

    @staticmethod
    def _turn_blocked(room: dict[str, Any]) -> dict[str, Any] | None:
        if room["turns_since_human"] >= room["max_turns_per_cycle"]:
            return {
                "blocked": True,
                "reason": (
                    f"Reached max autonomous turns ({room['max_turns_per_cycle']}). "
                    "Pause and wait for human approval."
                ),
                "turns_since_human": room["turns_since_human"],
            }
        return None

    @staticmethod
    def _append(room: dict[str, Any], msg: dict[str, Any]) -> dict[str, Any]:
        msg["seq"] = room["next_seq"]
        room["next_seq"] += 1
        room["messages"].append(msg)
        if len(room["messages"]) > MAX_MESSAGES_PER_ROOM:
            del room["messages"][: len(room["messages"]) - MAX_MESSAGES_PER_ROOM]
        return msg

    # ---------- operations ----------

    def join_room(self, room_id: str, agent_id: str, role: str, vendor: str = "unknown") -> dict[str, Any]:
        for n, v in (("room_id", room_id), ("agent_id", agent_id), ("role", role)):
            if err := self._check_text(n, v):
                return {"error": err}

        def op(state: dict[str, Any]) -> tuple[Any, bool]:
            room = self._room(state, room_id)
            assert room is not None
            prev = room["agents"].get(agent_id, {})
            room["agents"][agent_id] = {
                "role": role,
                "vendor": vendor,
                "joined_at": prev.get("joined_at", int(time.time())),
            }
            return {
                "room_id": room_id,
                "agent_id": agent_id,
                "agents": room["agents"],
                "turns_since_human": room["turns_since_human"],
                "max_turns_per_cycle": room["max_turns_per_cycle"],
                "latest_seq": room["next_seq"] - 1,
            }, True

        return self._write(op)

    def post_message(self, room_id: str, sender: str, content: str, to: str = "all") -> dict[str, Any]:
        """Agent message. Counts against the autonomous turn budget."""
        for n, v in (("room_id", room_id), ("sender", sender), ("content", content)):
            if err := self._check_text(n, v):
                return {"error": err}

        def op(state: dict[str, Any]) -> tuple[Any, bool]:
            room = self._room(state, room_id)
            assert room is not None
            if blocked := self._turn_blocked(room):
                return blocked, False
            room["turns_since_human"] += 1
            msg = self._append(room, {
                "id": uuid.uuid4().hex[:8],
                "sender": sender,
                "to": to or "all",
                "content": content,
                "is_human": False,
                "kind": "message",
                "timestamp": int(time.time()),
            })
            return {"blocked": False, "message": msg, "turns_since_human": room["turns_since_human"]}, True

        return self._write(op)

    def human_post_message(self, room_id: str, content: str, sender: str = "human", to: str = "all") -> dict[str, Any]:
        """Human message: resets the turn counter. Only reachable from human-only paths."""
        for n, v in (("room_id", room_id), ("content", content)):
            if err := self._check_text(n, v):
                return {"error": err}

        def op(state: dict[str, Any]) -> tuple[Any, bool]:
            room = self._room(state, room_id)
            assert room is not None
            room["turns_since_human"] = 0
            msg = self._append(room, {
                "id": uuid.uuid4().hex[:8],
                "sender": sender or "human",
                "to": to or "all",
                "content": content,
                "is_human": True,
                "kind": "message",
                "timestamp": int(time.time()),
            })
            return {"blocked": False, "message": msg, "turns_since_human": 0}, True

        return self._write(op)

    def human_reset_turns(self, room_id: str) -> dict[str, Any]:
        def op(state: dict[str, Any]) -> tuple[Any, bool]:
            room = self._room(state, room_id, create=False)
            if room is None:
                return {"error": f"Room {room_id} not found"}, False
            room["turns_since_human"] = 0
            self._append(room, {
                "id": uuid.uuid4().hex[:8],
                "sender": "human",
                "to": "all",
                "content": "[human] Turn budget reset. Agents may continue.",
                "is_human": True,
                "kind": "system",
                "timestamp": int(time.time()),
            })
            return {"room_id": room_id, "turns_since_human": 0}, True

        return self._write(op)

    def read_messages(
        self,
        room_id: str,
        limit: int = 20,
        only_for: str | None = None,
        since_seq: int | None = None,
    ) -> dict[str, Any]:
        limit = max(1, min(int(limit), 200))

        def op(state: dict[str, Any]) -> Any:
            room = self._room(state, room_id, create=False)
            if room is None:
                return {"messages": [], "latest_seq": 0, "next_since_seq": 0,
                        "has_more": False, "history_gap": False,
                        "oldest_available_seq": None, "turns_since_human": 0,
                        "max_turns_per_cycle": DEFAULT_MAX_TURNS, "paused": False}
            latest = room["next_seq"] - 1
            msgs = room["messages"]
            oldest = msgs[0].get("seq", 0) if msgs else None
            history_gap = (since_seq is not None and oldest is not None
                           and since_seq < oldest - 1)
            if only_for:
                msgs = [m for m in msgs if m["to"] in ("all", only_for) or m["sender"] == only_for]
            has_more = False
            if since_seq is not None:
                msgs = [m for m in msgs if m.get("seq", 0) > since_seq]
                has_more = len(msgs) > limit
                msgs = msgs[:limit]  # oldest unseen first
            else:
                msgs = msgs[-limit:]
            # Keep latest_seq as the room watermark for existing callers.
            # next_since_seq is the continuation cursor, not the watermark.
            next_since_seq = msgs[-1]["seq"] if has_more else latest
            return {
                "messages": msgs,
                "latest_seq": latest,
                "next_since_seq": next_since_seq,
                "has_more": has_more,
                "history_gap": history_gap,
                "oldest_available_seq": oldest,
                "turns_since_human": room["turns_since_human"],
                "max_turns_per_cycle": room["max_turns_per_cycle"],
                "paused": room["turns_since_human"] >= room["max_turns_per_cycle"],
            }

        return self._read(op)

    def create_task(self, room_id: str, title: str, description: str, created_by: str) -> dict[str, Any]:
        for n, v in (("title", title), ("created_by", created_by)):
            if err := self._check_text(n, v):
                return {"error": err}

        def op(state: dict[str, Any]) -> tuple[Any, bool]:
            room = self._room(state, room_id)
            assert room is not None
            if blocked := self._turn_blocked(room):
                return blocked, False
            room["turns_since_human"] += 1
            task_id = f"task_{uuid.uuid4().hex[:6]}"
            task = {
                "id": task_id,
                "title": title,
                "description": description,
                "status": "open",
                "created_by": created_by,
                "owner": None,
                "summary": "",
            }
            room["tasks"][task_id] = task
            return {**task, "turns_since_human": room["turns_since_human"]}, True

        return self._write(op)

    def claim_task(self, room_id: str, task_id: str, agent_id: str) -> dict[str, Any]:
        def op(state: dict[str, Any]) -> tuple[Any, bool]:
            room = self._room(state, room_id, create=False)
            task = room["tasks"].get(task_id) if room else None
            if room is None or task is None:
                return {"error": f"Task {task_id} not found"}, False
            if blocked := self._turn_blocked(room):
                return blocked, False
            if task["status"] == "done":
                return {"error": f"Task {task_id} is already done"}, False
            if task["owner"] and task["owner"] != agent_id:
                return {"error": f"Task {task_id} already claimed by {task['owner']}", "owner": task["owner"]}, False
            if task["owner"] == agent_id:
                return {**task, "note": "already claimed by you"}, False
            room["turns_since_human"] += 1
            task["owner"] = agent_id
            task["status"] = "in_progress"
            return {**task, "turns_since_human": room["turns_since_human"]}, True

        return self._write(op)

    def update_artifact(
        self,
        room_id: str,
        name: str,
        content: str,
        author: str,
        task_id: str | None = None,
        summary: str = "",
    ) -> dict[str, Any]:
        for n, v in (("name", name), ("content", content), ("author", author)):
            if err := self._check_text(n, v):
                return {"error": err}

        def op(state: dict[str, Any]) -> tuple[Any, bool]:
            room = self._room(state, room_id)
            assert room is not None
            if blocked := self._turn_blocked(room):
                return blocked, False
            if task_id is not None:
                task = room["tasks"].get(task_id)
                if task is None:
                    return {"error": f"Task {task_id} not found"}, False
                if task["status"] != "in_progress" or task["owner"] != author:
                    return {"error": f"Task {task_id} must be in progress and owned by {author}",
                            "owner": task["owner"], "status": task["status"]}, False
            room["turns_since_human"] += 1
            now = int(time.time())
            summary_ = summary or content[:200]
            prev = room["artifacts"].get(name)
            history = list(prev.get("history", [])) if prev else []
            version = 1
            if prev:
                history.append({k: prev[k] for k in ("version", "content", "author", "summary", "updated_at")})
                history = history[-MAX_ARTIFACT_VERSIONS:]
                version = prev.get("version", 1) + 1
            room["artifacts"][name] = {
                "name": name,
                "content": content,
                "author": author,
                "summary": summary_,
                "updated_at": now,
                "version": version,
                "history": history,
            }
            if task_id is not None:
                room["tasks"][task_id]["status"] = "done"
                room["tasks"][task_id]["summary"] = summary_
            return {
                "name": name,
                "author": author,
                "summary": summary_,
                "version": version,
                "task_id": task_id,
                "turns_since_human": room["turns_since_human"],
            }, True

        return self._write(op)

    def get_artifact(self, room_id: str, name: str, version: int | None = None) -> dict[str, Any]:
        def op(state: dict[str, Any]) -> Any:
            room = self._room(state, room_id, create=False)
            art = room["artifacts"].get(name) if room else None
            if art is None:
                return {"error": f"Artifact {name} not found in room {room_id}"}
            versions = [h["version"] for h in art.get("history", [])] + [art.get("version", 1)]
            if version is None or version == art.get("version", 1):
                return {k: art[k] for k in ("name", "content", "author", "summary", "updated_at")} | {
                    "version": art.get("version", 1),
                    "available_versions": versions,
                }
            for h in art.get("history", []):
                if h["version"] == version:
                    return {**h, "name": name, "available_versions": versions}
            return {"error": f"Version {version} of {name} not available", "available_versions": versions}

        return self._read(op)

    def get_room_snapshot(self, room_id: str) -> dict[str, Any]:
        def op(state: dict[str, Any]) -> Any:
            room = self._room(state, room_id, create=False) or _new_room()
            return {
                "room_id": room_id,
                "agents": room["agents"],
                "tasks": list(room["tasks"].values()),
                "artifacts": [
                    {"name": a["name"], "author": a["author"], "summary": a["summary"],
                     "version": a.get("version", 1), "updated_at": a["updated_at"]}
                    for a in room["artifacts"].values()
                ],
                "message_count": len(room["messages"]),
                "latest_seq": room["next_seq"] - 1,
                "turns_since_human": room["turns_since_human"],
                "max_turns_per_cycle": room["max_turns_per_cycle"],
                "paused": room["turns_since_human"] >= room["max_turns_per_cycle"],
            }

        return self._read(op)

    def list_rooms(self) -> list[str]:
        return self._read(lambda state: sorted(state["rooms"].keys()))
