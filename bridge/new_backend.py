"""Scripted stub of the NEW-generation backend (single final result).

Protocol on each connection::

    proxy -> new : CALL {cid, op, idempotency_key, args, resume?}
    new   -> proxy: FINAL {new_id, cid, outcome, ...}   # the only reply

The new backend honours ``idempotency_key``: repeated CALLs with the same key
(hand-off retries, proxy restart recovery) get the cached FINAL instead of
executing twice.  A CALL carrying ``resume`` (cross-version token from the
classifier) is recorded as a resumed continuation of the old request.
"""
from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field
from typing import Any

from .protocol import T_CALL, T_FINAL, recv_frame, send_frame


@dataclass
class NewStep:
    delay: float = 0.03                 # processing delay before the single FINAL
    outcome: str = "ok"
    code: str = "NEW_OK"
    message: str = ""
    data: dict[str, Any] | None = None
    drop: bool = False                  # close without FINAL (transport fault)
    abort: bool = False
    query_delay: float = 0.0


class NewStub:
    def __init__(
        self,
        script: dict[str, NewStep] | list[NewStep] | None = None,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        default_step: NewStep | None = None,
    ) -> None:
        self.host = host
        self.port = port
        if isinstance(script, list):
            self._script_list = list(script)
            self._script_by_key: dict[str, NewStep] = {}
        else:
            self._script_list = []
            self._script_by_key = dict(script or {})
        self._default_step = default_step or NewStep()
        self._next_list_index = 0
        self._server: asyncio.AbstractServer | None = None
        self._tasks: set[asyncio.Task] = set()
        self._dedup: dict[str, dict[str, Any]] = {}
        self.calls: list[dict[str, Any]] = []
        self.log: list[dict[str, Any]] = []

    async def start(self) -> int:
        # The wrapper tracks the per-connection handler task (asyncio creates
        # it internally for the start_server callback) and guarantees the
        # socket is closed even when the handler is cancelled mid-sleep.
        self._server = await asyncio.start_server(
            self._serve_connection, self.host, self.port)
        self.port = self._server.sockets[0].getsockname()[1]
        return self.port

    async def _serve_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
    ) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
        try:
            await self._handle(reader, writer)
        finally:
            if not writer.is_closing():
                try:
                    writer.close()
                except OSError:
                    pass
            try:
                await writer.wait_closed()
            except (ConnectionError, OSError, RuntimeError):
                pass

    async def aclose(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)
        self._tasks.clear()

    def _pick_step(self, key: str | None) -> NewStep:
        if key is not None and key in self._script_by_key:
            return self._script_by_key[key]
        if self._script_list:
            idx = self._next_list_index
            self._next_list_index += 1
            return self._script_list[min(idx, len(self._script_list) - 1)]
        return self._default_step

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            msg = await recv_frame(reader)
        except Exception:  # noqa: BLE001
            writer.close()
            return
        if msg.get("type") != T_CALL:
            writer.close()
            return

        cid = str(msg.get("cid", ""))
        key = msg.get("idempotency_key")
        resume = msg.get("resume")
        step = self._pick_step(key)
        loop = asyncio.get_running_loop()
        call_record = {
            "t": loop.time(), "cid": cid, "key": key, "op": msg.get("op"),
            "resumed_from": (resume or {}).get("old_id") if isinstance(resume, dict) else None,
            "dedup_hit": False,
        }
        self.calls.append(call_record)
        self.log.append({"event": "call", **call_record})

        # Idempotency replay: same key -> same terminal, no re-processing.
        if key is not None and key in self._dedup:
            call_record["dedup_hit"] = True
            cached = self._dedup[key]
            try:
                await send_frame(writer, dict(cached))
            except (ConnectionError, OSError):
                pass
            writer.close()
            return

        await asyncio.sleep(step.delay)
        if step.drop:
            self.log.append({"event": "drop", "t": loop.time(), "cid": cid, "abort": step.abort})
            try:
                if step.abort and writer.transport is not None:
                    writer.transport.abort()
                else:
                    writer.close()
                    await writer.wait_closed()
            except (ConnectionError, OSError, RuntimeError):
                pass
            return

        new_id = f"new-{uuid.uuid4().hex[:12]}"
        data = dict(step.data) if step.data is not None else {
            "new_id": new_id,
            "echo_op": msg.get("op"),
        }
        if resume and isinstance(resume, dict):
            data["resumed_from_old"] = resume.get("old_id")
            data["resume_token"] = resume
        final = {
            "type": T_FINAL,
            "new_id": new_id,
            "cid": cid,
            "terminal": True,
            "outcome": step.outcome,
            "code": step.code,
            "message": step.message or f"new backend final for {cid}",
            "data": data,
            "processed_by": "new-generation-v2",
        }
        if key is not None:
            self._dedup[key] = final
        self.log.append({"event": "final_sent", "t": loop.time(),
                         "cid": cid, "new_id": new_id, "outcome": step.outcome})
        try:
            await send_frame(writer, final)
        except (ConnectionError, OSError):
            pass
        writer.close()
        try:
            await writer.wait_closed()
        except (ConnectionError, OSError):
            pass
