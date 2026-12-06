"""Scripted stub of the OLD-generation backend (two confirmations).

Protocol on each connection::

    proxy -> old : SUBMIT {cid, op, idempotency_key, args}
    old   -> proxy: ACCEPT {old_id, cid, accepted_at}   # confirmation #1
    old   -> proxy: RESULT {old_id, cid, outcome, ...}    # confirmation #2

The stub is driven by an :class:`OldStep` script keyed by the request's
``idempotency_key`` (the benchmark gives every request a unique key, so receipt
order is fully controlled).  It can:

* delay ACCEPT and the terminal RESULT independently;
* send a business ``error`` as the terminal state;
* drop the connection (FIN or RST via ``transport.abort``) after ACCEPT,
  with or without killing the backend job (so out-of-band QUERY can report
  ``done`` / ``accepted`` / ``lost``);
* answer ``QUERY`` status lookups, which the proxy uses for restart
  recovery and for reconciling late terminals after a handoff detach.

The stub keeps an in-memory job table: acceptance is durable *inside the stub*
even if the push connection dies, mirroring a real old backend that has
already accepted work.
"""
from __future__ import annotations

import asyncio
import dataclasses
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from .protocol import (
    T_ACCEPT,
    T_QUERY,
    T_RESULT,
    T_STATE,
    T_SUBMIT,
    recv_frame,
    send_frame,
)


@dataclass
class OldStep:
    """Scripted behaviour for one old-backend request key."""

    accept_delay: float = 0.01          # seconds before ACCEPT
    complete_after: float | None = 0.05  # seconds after ACCEPT until job terminal; None = never
    outcome: str = "ok"                 # "ok" | "error" — the backend terminal outcome
    code: str = "OLD_OK"
    message: str = ""
    data: dict[str, Any] | None = None
    # Transport fault: close/abort the submit connection this many seconds
    # after ACCEPT, before/around the RESULT.  None = healthy connection.
    drop_after: float | None = None
    abort: bool = False                 # True -> RST (transport.abort), False -> FIN close
    drop_kills_job: bool = False        # True -> the backend job is lost with the connection
    query_delay: float = 0.005          # small delay for QUERY answers


@dataclass
class _Job:
    old_id: str
    cid: str
    key: str | None
    step: OldStep
    accepted_loop_time: float
    result_ready_loop_time: float | None
    result: dict[str, Any] | None = None
    state: str = "accepted"             # accepted | done | lost
    push_sent: bool = False
    accept_sent_at: float | None = None
    result_sent_at: float | None = None
    dropped_at: float | None = None


class OldStub:
    def __init__(
        self,
        script: dict[str, OldStep] | list[OldStep] | None = None,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        default_step: OldStep | None = None,
    ) -> None:
        self.host = host
        self.port = port
        if isinstance(script, list):
            self._script_list = list(script)
            self._script_by_key: dict[str, OldStep] = {}
        else:
            self._script_list: list[OldStep] = []
            self._script_by_key = dict(script or {})
        self._default_step = default_step or OldStep()
        self._next_list_index = 0
        self._server: asyncio.AbstractServer | None = None
        self._tasks: set[asyncio.Task] = set()
        self._jobs: dict[str, _Job] = {}
        self._jobs_by_cid: dict[str, _Job] = {}
        # Receipt log with loop-clock timestamps, for order verification.
        self.log: list[dict[str, Any]] = []
        self._loop: asyncio.AbstractEventLoop | None = None

    # ------------------------------------------------------------ lifecycle

    async def start(self) -> int:
        self._loop = asyncio.get_running_loop()
        # The wrapper tracks the per-connection handler task (asyncio creates
        # it internally for the start_server callback) and guarantees the
        # socket is closed even when teardown cancels a handler mid-read/sleep.
        self._server = await asyncio.start_server(
            self._serve_connection, self.host, self.port)
        sock = self._server.sockets[0]
        self.port = sock.getsockname()[1]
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

    def _spawn(self, coro) -> asyncio.Task:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    def _pick_step(self, key: str | None) -> OldStep:
        if key is not None and key in self._script_by_key:
            return self._script_by_key[key]
        if self._script_list:
            idx = self._next_list_index
            self._next_list_index += 1
            return self._script_list[min(idx, len(self._script_list) - 1)]
        return self._default_step

    # ------------------------------------------------------------ inspection

    def job(self, old_id: str) -> _Job | None:
        return self._jobs.get(old_id)

    def jobs(self) -> list[_Job]:
        return list(self._jobs.values())

    def accepted_count(self) -> int:
        return len(self._jobs)

    # ------------------------------------------------------------ connections

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            msg = await recv_frame(reader)
        except (EOFError, asyncio.IncompleteReadError, Exception):  # noqa: BLE001
            writer.close()
            return
        mtype = msg.get("type")
        if mtype == T_QUERY:
            await self._handle_query(msg, writer)
            return
        if mtype == T_SUBMIT:
            await self._handle_submit(msg, reader, writer)
            return
        writer.close()

    async def _handle_query(self, msg: dict[str, Any], writer: asyncio.StreamWriter) -> None:
        step_delay = self._default_step.query_delay
        old_id = msg.get("old_id")
        job = self._jobs.get(old_id) if old_id else None
        if job is not None:
            step_delay = job.step.query_delay
        await asyncio.sleep(step_delay)
        if job is None:
            state_msg = {"type": T_STATE, "old_id": old_id, "state": "unknown", "result": None}
        else:
            now = self._loop.time() if self._loop else time.monotonic()
            if job.state == "lost":
                state = "lost"
                result = None
            elif job.result is not None and job.result_ready_loop_time is not None \
                    and now >= job.result_ready_loop_time:
                state = "done"
                result = job.result
            else:
                state = "accepted"
                result = None
            state_msg = {
                "type": T_STATE, "old_id": old_id, "cid": job.cid,
                "state": state, "result": result,
            }
        try:
            await send_frame(writer, state_msg)
        except (ConnectionError, OSError):
            pass
        writer.close()
        try:
            await writer.wait_closed()
        except (ConnectionError, OSError):
            pass

    async def _handle_submit(
        self, msg: dict[str, Any], reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        cid = str(msg.get("cid", ""))
        key = msg.get("idempotency_key")
        step = self._pick_step(key)
        loop = asyncio.get_running_loop()

        await asyncio.sleep(step.accept_delay)
        old_id = f"old-{uuid.uuid4().hex[:12]}"
        accepted_at = loop.time()
        ready_at = accepted_at + step.complete_after if step.complete_after is not None else None
        job = _Job(
            old_id=old_id, cid=cid, key=key, step=step,
            accepted_loop_time=accepted_at, result_ready_loop_time=ready_at,
        )
        self._jobs[old_id] = job
        self._jobs_by_cid[cid] = job
        job.accept_sent_at = loop.time()
        self.log.append({"event": "accept", "t": job.accept_sent_at,
                         "old_id": old_id, "cid": cid, "key": key})
        try:
            await send_frame(writer, {
                "type": T_ACCEPT, "old_id": old_id, "cid": cid,
                "accepted_at": time.time(), "protocol": "v1-two-confirm",
            })
        except (ConnectionError, OSError) as exc:
            self.log.append({"event": "accept_send_failed", "t": loop.time(),
                             "old_id": old_id, "error": repr(exc)})
            writer.close()
            return

        # Schedule the terminal delivery and/or the transport drop.
        self._spawn(self._deliver_terminal(job, writer))
        if step.drop_after is not None:
            self._spawn(self._drop_connection(job, writer))

        # Keep the handler alive until the proxy closes the connection (or a
        # fault task aborts it); a second frame is not expected on this leg.
        try:
            while True:
                extra = await recv_frame(reader)
                if extra.get("type") != T_SUBMIT:
                    # Protocol violation on a request-scoped connection: stop.
                    break
        except (EOFError, asyncio.IncompleteReadError, ConnectionError, OSError,
                Exception):  # noqa: BLE001
            pass
        finally:
            if job.dropped_at is None:
                writer.close()

    async def _deliver_terminal(self, job: _Job, writer: asyncio.StreamWriter) -> None:
        step = job.step
        if step.complete_after is None:
            return  # scripted "never sends the second confirmation"
        await asyncio.sleep(step.complete_after)
        loop = asyncio.get_running_loop()
        result = {
            "outcome": step.outcome,
            "code": step.code,
            "message": step.message or f"old backend terminal for {job.old_id}",
            "data": step.data if step.data is not None else {
                "old_id": job.old_id, "echo_op": None,
            },
        }
        # The backend job reaches its terminal state even if the push socket is
        # already gone (durable acceptance).  QUERY can still retrieve it.
        job.result = result
        job.state = "done"
        job.result_ready_loop_time = loop.time()
        self.log.append({"event": "terminal_ready", "t": loop.time(),
                         "old_id": job.old_id, "cid": job.cid, "outcome": step.outcome})
        if job.dropped_at is not None:
            return  # connection was dropped first; terminal only reachable via QUERY
        try:
            job.result_sent_at = loop.time()
            job.push_sent = True
            await send_frame(writer, {
                "type": T_RESULT, "old_id": job.old_id, "cid": job.cid,
                "terminal": True, **result,
            })
            self.log.append({"event": "result_sent", "t": job.result_sent_at,
                             "old_id": job.old_id, "cid": job.cid,
                             "outcome": step.outcome})
        except (ConnectionError, OSError, RuntimeError) as exc:
            self.log.append({"event": "result_send_failed", "t": loop.time(),
                             "old_id": job.old_id, "error": repr(exc)})

    async def _drop_connection(self, job: _Job, writer: asyncio.StreamWriter) -> None:
        await asyncio.sleep(job.step.drop_after or 0.0)
        loop = asyncio.get_running_loop()
        job.dropped_at = loop.time()
        self.log.append({"event": "drop", "t": job.dropped_at,
                         "old_id": job.old_id, "cid": job.cid,
                         "abort": job.step.abort, "kills_job": job.step.drop_kills_job})
        if job.step.drop_kills_job:
            job.state = "lost"
            job.result = None
            job.result_ready_loop_time = None
        transport = writer.transport
        try:
            if job.step.abort and transport is not None:
                transport.abort()  # RST-like immediate teardown
            else:
                writer.close()
                await writer.wait_closed()
        except (ConnectionError, OSError, RuntimeError):
            pass
