"""Upstream (proxy -> backend) connection sessions.

The old-generation exchange is a request-scoped TCP connection carrying the
two confirmations; :class:`OldSession` owns its reader task and exposes a
single ``terminal`` future that resolves with exactly one of:

* ``OldTerminal(kind="terminal")`` — a real backend RESULT frame (terminal state,
  ok or business error — the proxy must answer from it);
* ``OldTerminal(kind="disconnect")`` — EOF / reset / frame error before the
  second confirmation (a transport fault, distinct from a timeout).

A proxy-side timeout is decided by the driver racing a timer; the session is
then closed explicitly.  :func:`old_query_status` opens a short-lived
``old-reconcile`` connection for out-of-band status (restart recovery and
late-terminal reconciliation after a handoff detach).
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

from .ledger import ConnectionLedger
from .protocol import (
    T_QUERY,
    T_SUBMIT,
    T_CALL,
    FrameError,
    recv_frame,
    send_frame,
)


class OldUnavailable(Exception):
    """The old backend could not complete the first confirmation."""


class NewCallError(Exception):
    def __init__(self, kind: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind  # "timeout" | "disconnect" | "bad"


@dataclass
class OldTerminal:
    kind: str  # "terminal" | "disconnect"
    msg: dict[str, Any]


class OldSession:
    def __init__(self, cfg: Any, ledger: ConnectionLedger, cid: str) -> None:
        self.cfg = cfg
        self.ledger = ledger
        self.cid = cid
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.conn_id: int | None = None
        self.old_id: str | None = None
        self.terminal: asyncio.Future[OldTerminal] | None = None
        self._reader_task: asyncio.Task | None = None

    @property
    def peer(self) -> str:
        return f"{self.cfg.old_host}:{self.cfg.old_port}"

    async def submit(self, op: str, idempotency_key: str | None, args: dict[str, Any]) -> dict[str, Any]:
        """Open the request connection, send SUBMIT, read the ACCEPT."""
        self.conn_id = self.ledger.open("old", "old-submit", peer=self.peer, cid=self.cid)
        try:
            self.reader, self.writer = await asyncio.wait_for(
                asyncio.open_connection(self.cfg.old_host, self.cfg.old_port),
                timeout=self.cfg.upstream_connect_timeout,
            )
        except (OSError, asyncio.TimeoutError) as exc:
            self.ledger.close(self.conn_id)
            self.conn_id = None
            raise OldUnavailable(f"cannot connect to old backend {self.peer}: {exc}") from exc

        loop = asyncio.get_running_loop()
        self.terminal = loop.create_future()
        try:
            await send_frame(self.writer, {
                "type": T_SUBMIT,
                "cid": self.cid,
                "op": op,
                "idempotency_key": idempotency_key,
                "args": args,
            })
            accept = await asyncio.wait_for(
                recv_frame(self.reader), timeout=self.cfg.old_accept_timeout
            )
        except (asyncio.TimeoutError, FrameError, EOFError, OSError) as exc:
            await self.aclose()
            raise OldUnavailable(f"old backend first confirmation (ACCEPT) not received: {exc}") from exc

        if accept.get("type") != "ACCEPT" or not accept.get("old_id"):
            await self.aclose()
            raise OldUnavailable(f"unexpected frame as first confirmation: {accept!r}")

        self.old_id = str(accept["old_id"])
        self._reader_task = asyncio.create_task(self._read_loop(), name=f"old-read-{self.cid}")
        return accept

    async def _read_loop(self) -> None:
        try:
            assert self.reader is not None
            while True:
                msg = await recv_frame(self.reader)
                if msg.get("type") == "RESULT":
                    if self.terminal is not None and not self.terminal.done():
                        self.terminal.set_result(OldTerminal("terminal", msg))
                    return
                # Unexpected frames are ignored; the protocol has no other
                # server->proxy frames on this leg besides ACCEPT/RESULT.
        except asyncio.CancelledError:
            raise
        except EOFError:
            self._fail_disconnect("connection closed by old backend before RESULT (EOF)")
        except (ConnectionResetError, OSError, FrameError) as exc:
            self._fail_disconnect(f"old connection transport error: {type(exc).__name__}: {exc}")
        finally:
            await self._close_transport()

    def _fail_disconnect(self, reason: str) -> None:
        if self.terminal is not None and not self.terminal.done():
            self.terminal.set_result(OldTerminal("disconnect", {"reason": reason}))

    async def detach(self) -> None:
        """Release the old request connection immediately (handoff path).

        The old backend's durable job is reconciled out-of-band via QUERY;
        the proxy no longer waits for its second confirmation on this socket.
        """
        await self.aclose()

    async def aclose(self) -> None:
        task = self._reader_task
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        self._reader_task = None
        await self._close_transport()

    async def _close_transport(self) -> None:
        if self.writer is not None:
            try:
                self.writer.close()
            except OSError:
                pass
        self.ledger.close(self.conn_id)
        self.conn_id = None


async def old_query_status(
    cfg: Any,
    ledger: ConnectionLedger,
    old_id: str,
    *,
    cid: str | None = None,
    timeout: float = 2.0,
) -> dict[str, Any] | None:
    """Query the old backend for a job's current state. Returns None on failure."""
    conn_id = ledger.open(
        "old", "old-reconcile", peer=f"{cfg.old_host}:{cfg.old_port}",
        old_id=old_id, cid=cid,
    )
    writer: asyncio.StreamWriter | None = None
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(cfg.old_host, cfg.old_port),
            timeout=cfg.upstream_connect_timeout,
        )
        await send_frame(writer, {"type": T_QUERY, "old_id": old_id})
        state = await asyncio.wait_for(recv_frame(reader), timeout=timeout)
        return state
    except (OSError, asyncio.TimeoutError, FrameError, EOFError):
        return None
    finally:
        if writer is not None:
            try:
                writer.close()
            except OSError:
                pass
        ledger.close(conn_id)


async def new_call(
    cfg: Any,
    ledger: ConnectionLedger,
    cid: str,
    rec: dict[str, Any],
    decision: Any | None = None,
    *,
    tag: str = "new-direct",
) -> dict[str, Any]:
    """Perform one NEW-generation CALL and return the single FINAL frame."""
    conn_id = ledger.open(
        "new", tag, peer=f"{cfg.new_host}:{cfg.new_port}", cid=cid,
        old_id=rec.get("old_id"),
    )
    writer: asyncio.StreamWriter | None = None
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(cfg.new_host, cfg.new_port),
            timeout=cfg.upstream_connect_timeout,
        )
        payload: dict[str, Any] = {
            "type": T_CALL,
            "cid": cid,
            "op": rec["op"],
            "idempotency_key": rec.get("idempotency_key"),
            "args": rec.get("args") or {},
        }
        if decision is not None and getattr(decision, "resume_token", None):
            payload["resume"] = decision.resume_token
        await send_frame(writer, payload)
        final = await asyncio.wait_for(recv_frame(reader), timeout=cfg.new_call_timeout)
        if final.get("type") != "FINAL":
            raise NewCallError("bad", f"expected FINAL, got {final.get('type')!r}")
        return final
    except asyncio.TimeoutError as exc:
        raise NewCallError("timeout", f"new backend did not return FINAL within {cfg.new_call_timeout}s") from exc
    except (OSError, EOFError, FrameError) as exc:
        raise NewCallError("disconnect", f"new backend connection failed: {type(exc).__name__}: {exc}") from exc
    finally:
        if writer is not None:
            try:
                writer.close()
            except OSError:
                pass
        ledger.close(conn_id)
