"""The generation-bridging request proxy.

Routing and settlement rules
----------------------------
* While ``mode == "old"`` (the initial state) every new client REQ drives the
  old two-confirmation exchange and answers from the old RESULT.
* :meth:`Proxy.cutover` flips routing for *new* requests to the new backend and
  signals every correlation that is currently parked at ``OLD_ACCEPTED``.
* Each correlation has exactly one driver task and exactly one persisted
  terminal answer (CAS).  The driver races the old second confirmation against
  (a) the proxy-side result timeout, (b) transport disconnect delivery and
  (c) the cutover/handoff signal.  These three are handled as distinct paths.
* Strategy ``drain``: the accepted set keeps waiting on the old leg; nothing is
  transferred.  Strategy ``auto`` (benchmark name ``handoff``): the classifier
  moves the safe subset to the new backend (reissue or resume token), releases
  the old request connection immediately, answers the client from the new FINAL,
  and reconciles the old job out-of-band so a late old terminal is recorded as
  a separate event rather than overwriting the answer.  The ``drain_only``
  subset stays on the old leg; an abnormal old leg yields an explicit
  ``in_doubt`` answer with a persistent reconcile handle.
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any

from .classification import CutoverConfig, ConvertKind, classify, partition_resumable
from .ledger import ConnectionLedger
from .protocol import (
    C_BAD_REQUEST,
    C_ERR_NEW,
    C_ERR_OLD,
    C_HANDOFF_FAILED_DOUBT,
    C_INTERNAL,
    C_NEW_DISCONNECT_DOUBT,
    C_NEW_TIMEOUT_DOUBT,
    C_OK_HANDOFF,
    C_OK_NEW,
    C_OK_OLD,
    C_OK_RESUME,
    C_OLD_DISCONNECT_DOUBT,
    C_OLD_UNAVAILABLE,
    C_OLD_TIMEOUT_DOUBT,
    C_PROXY_WAIT_TIMEOUT,
    OUT_ERROR,
    OUT_IN_DOUBT,
    OUT_OK,
    T_REQ,
    T_STATUS_REQ,
    T_STATUS_RESP,
    recv_frame,
    response,
    send_frame,
)
from .store import (
    EV_ANSWER,
    EV_CUTOVER,
    EV_HANDOFF_DECISION,
    EV_HANDOFF_DETACH,
    EV_IN_DOUBT,
    EV_LATE_TERMINAL,
    EV_NEW_FINAL,
    EV_OLD_ACCEPT,
    EV_OLD_DISCONNECT,
    EV_OLD_LOST,
    EV_OLD_TERMINAL,
    EV_OLD_TIMEOUT,
    EV_RECEIVED,
    EV_RECOVERY,
    EV_RETRY,
    RC_DONE,
    RC_LOST,
    RC_PENDING,
    ST_ANSWERED,
    ST_HANDOFFING,
    ST_IN_DOUBT,
    ST_NEW_DONE,
    ST_OLD_ACCEPTED,
    ST_OLD_TERMINAL,
    Store,
)
from .upstream import NewCallError, OldSession, OldUnavailable, new_call, old_query_status

logger = logging.getLogger("bridge.proxy")


@dataclass
class ProxyConfig:
    host: str = "127.0.0.1"
    port: int = 0                     # 0 -> ephemeral (tests/benchmark)
    old_host: str = "127.0.0.1"
    old_port: int = 0
    new_host: str = "127.0.0.1"
    new_port: int = 0
    db_path: str = ":memory:"
    old_accept_timeout: float = 3.0
    old_result_timeout: float = 2.0   # wait for the SECOND confirmation after ACCEPT
    upstream_connect_timeout: float = 3.0
    new_call_timeout: float = 3.0
    front_wait_timeout: float = 20.0  # how long a client handler waits for its answer
    reconcile_interval: float = 0.03   # initial QUERY poll interval (exponential backoff)
    reconcile_max_delay: float = 0.25  # cap for the backoff poll interval
    reconcile_deadline_s: float = 3.0  # max wall time a reconciler polls
    reconcile_max_attempts: int = 100
    start_mode: str = "old"            # "old" | "new"
    strategy: str = "auto"            # "auto" | "drain" — policy at cutover/fault
    shared_idempotency_namespace: bool = True
    allow_resume: bool = True
    reconcile_after_handoff: bool = True
    recover_on_start: bool = True


@dataclass
class CorrelationRuntime:
    session: OldSession | None
    handoff: asyncio.Event = field(default_factory=asyncio.Event)


class Proxy:
    def __init__(
        self,
        config: ProxyConfig | None = None,
        *,
        store: Store | None = None,
        ledger: ConnectionLedger | None = None,
    ) -> None:
        self.cfg = config or ProxyConfig()
        self.store = store or Store(self.cfg.db_path)
        self.ledger = ledger or ConnectionLedger()
        self._server: asyncio.AbstractServer | None = None
        self.port: int | None = None
        self.mode: str = self.cfg.start_mode
        self.strategy: str = self.cfg.strategy
        self.cutover_done = False
        self.plan: dict[str, Any] | None = None
        self._waiters: dict[str, set[asyncio.Future]] = defaultdict(set)
        self._drivers: dict[str, asyncio.Task] = {}
        self._runtime: dict[str, CorrelationRuntime] = {}
        self._reconcile_tasks: set[asyncio.Task] = set()
        self._front_tasks: set[asyncio.Task] = set()
        self._stopping = False

    # ------------------------------------------------------------------ lifecycle

    async def start(self) -> int:
        self._server = await asyncio.start_server(self._on_front, self.cfg.host, self.cfg.port)
        self.port = self._server.sockets[0].getsockname()[1]
        logger.info("proxy listening on %s:%s (mode=%s)", self.cfg.host, self.port, self.mode)
        if self.cfg.recover_on_start:
            await self.recover()
        return self.port

    async def aclose(self) -> None:
        self._stopping = True
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        for task in list(self._drivers.values()):
            task.cancel()
        if self._drivers:
            await asyncio.gather(*list(self._drivers.values()), return_exceptions=True)
        for task in list(self._reconcile_tasks):
            task.cancel()
        if self._reconcile_tasks:
            await asyncio.gather(*list(self._reconcile_tasks), return_exceptions=True)
        # Close established front connections: cancel their frame loops so the
        # client sockets get FIN/RST and a restart can be exercised cleanly.
        for task in list(self._front_tasks):
            task.cancel()
        if self._front_tasks:
            await asyncio.gather(*list(self._front_tasks), return_exceptions=True)
        self.store.close()
        logger.info("proxy closed; ledger opened=%s closed=%s",
                    self.ledger.opened_total, self.ledger.closed_total)

    async def drain_background(self, timeout: float = 10.0) -> None:
        """Wait for all out-of-band reconciliation tasks to finish."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while self._reconcile_tasks:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise TimeoutError(
                    f"{len(self._reconcile_tasks)} reconciliation tasks still running"
                )
            await asyncio.wait_for(
                asyncio.gather(*list(self._reconcile_tasks), return_exceptions=True),
                timeout=remaining,
            )

    async def wait_accepted(self, n: int, timeout: float = 10.0) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while self.store.count_state(ST_OLD_ACCEPTED) < n:
            if loop.time() > deadline:
                raise TimeoutError(
                    f"waited for {n} ACCEPTs but only "
                    f"{self.store.count_state(ST_OLD_ACCEPTED)} reached OLD_ACCEPTED"
                )
            await asyncio.sleep(0.005)

    # ------------------------------------------------------------------ front leg

    async def _on_front(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._front_tasks.add(task)
            task.add_done_callback(self._front_tasks.discard)
        peer = writer.get_extra_info("peername")
        peer_s = f"{peer[0]}:{peer[1]}" if peer else "?"
        conn_id = self.ledger.open("front", "client", peer=peer_s)
        try:
            while not self._stopping:
                try:
                    msg = await recv_frame(reader)
                except EOFError:
                    break
                except (ConnectionResetError, asyncio.IncompleteReadError, OSError):
                    # Client vanished (FIN/RST) mid-connection: normal teardown.
                    break
                except Exception as exc:  # FrameError / malformed payload
                    logger.warning("front frame error: %r", exc)
                    await self._safe_send(writer, response(
                        None, outcome=OUT_ERROR, code=C_BAD_REQUEST,
                        message=f"malformed frame: {exc}"))
                    break
                mtype = msg.get("type")
                if mtype == T_REQ:
                    await self._handle_req(msg, writer)
                elif mtype == T_STATUS_REQ:
                    await self._handle_status(msg, writer)
                else:
                    await self._safe_send(writer, response(
                        msg.get("id") if isinstance(msg.get("id"), str) else None,
                        outcome=OUT_ERROR, code=C_BAD_REQUEST,
                        message=f"unknown frame type {mtype!r}"))
        finally:
            self.ledger.close(conn_id)
            try:
                writer.close()
            except OSError:
                pass

    @staticmethod
    async def _safe_send(writer: asyncio.StreamWriter, msg: dict[str, Any]) -> None:
        try:
            await send_frame(writer, msg)
        except (ConnectionError, OSError, RuntimeError) as exc:
            logger.debug("failed to write front response: %r", exc)

    async def _handle_req(self, msg: dict[str, Any], writer: asyncio.StreamWriter) -> None:
        cid = msg.get("id")
        op = msg.get("op")
        if not isinstance(cid, str) or not cid or not isinstance(op, str) or not op:
            await self._safe_send(writer, response(
                cid if isinstance(cid, str) else None,
                outcome=OUT_ERROR, code=C_BAD_REQUEST,
                message="REQ requires non-empty string fields 'id' and 'op'"))
            return
        args = msg.get("args") if isinstance(msg.get("args"), dict) else {}
        key = msg.get("idempotency_key")
        key = key if isinstance(key, str) and key else None
        peer = writer.get_extra_info("peername")
        addr = f"{peer[0]}:{peer[1]}" if peer else ""

        existing = self.store.get(cid)
        rec = self.store.insert_request(
            cid, op=op, args=args, idempotency_key=key, client_addr=addr
        )
        if existing is None:
            self.store.add_event(cid, EV_RECEIVED, {"op": op, "idempotency_key": key})
        else:
            self.store.add_event(cid, EV_RETRY, {"state": rec["state"]})

        # Idempotent client retry of an already-settled correlation: replay the
        # persisted terminal answer without touching either backend.
        if rec.get("answer") is not None:
            await self._safe_send(writer, rec["answer"])
            return

        self._ensure_driver(cid)
        loop = asyncio.get_running_loop()
        waiter = loop.create_future()
        self._waiters[cid].add(waiter)
        try:
            answer = await asyncio.wait_for(waiter, timeout=self.cfg.front_wait_timeout)
        except asyncio.TimeoutError:
            # This is a handler-side wait deadline, NOT the correlation's
            # terminal state: the driver keeps going and persists the real
            # outcome; the client can poll STATUS_REQ with the same id.
            answer = response(
                cid, outcome=OUT_IN_DOUBT, code=C_PROXY_WAIT_TIMEOUT,
                message="proxy wait deadline elapsed before the backend terminal; "
                        "poll STATUS_REQ with this request id",
                extra={"reconcile_id": cid},
            )
        finally:
            self._waiters[cid].discard(waiter)
        await self._safe_send(writer, answer)

    async def _handle_status(self, msg: dict[str, Any], writer: asyncio.StreamWriter) -> None:
        cid = msg.get("id")
        if not isinstance(cid, str) or not cid:
            await self._safe_send(writer, {
                "type": T_STATUS_RESP, "id": None, "status": "bad_request",
                "message": "STATUS_REQ requires string 'id'"})
            return
        rec = self.store.get(cid)
        if rec is None:
            await self._safe_send(writer, {
                "type": T_STATUS_RESP, "id": cid, "status": "unknown",
                "message": "no correlation with this id"})
            return
        # The CAS-settled answer is the immutable client-facing result.  A
        # later reconciliation (late old RESULT / lost job) lives in the
        # separate reconcile columns and is surfaced as ``late_terminal``; it
        # never rewrites the answer already delivered to the client.
        if rec.get("answer") is not None:
            status = "answered" if rec["state"] != ST_IN_DOUBT else "in_doubt"
            payload: dict[str, Any] = {
                "type": T_STATUS_RESP, "id": cid, "status": status,
                "state": rec["state"], "answer": rec["answer"],
                "reconcile_state": rec.get("reconcile_state"),
            }
            if rec.get("reconcile") is not None and rec.get("reconcile_state") == RC_DONE:
                payload["late_terminal"] = rec["reconcile"]
            await self._safe_send(writer, payload)
            return
        await self._safe_send(writer, {
            "type": T_STATUS_RESP, "id": cid, "status": "pending",
            "state": rec["state"], "old_req_id": rec.get("old_id"),
            "new_req_id": rec.get("new_id"),
        })

    # ------------------------------------------------------------------ drivers

    def _ensure_driver(self, cid: str) -> asyncio.Task:
        task = self._drivers.get(cid)
        if task is None or task.done():
            task = asyncio.create_task(self._drive(cid), name=f"correlation-{cid}")
            self._drivers[cid] = task
            task.add_done_callback(
                lambda t, c=cid: self._drivers.pop(c, None)
                if self._drivers.get(c) is t else None
            )
        return task

    def _publish(self, cid: str, answer: dict[str, Any]) -> None:
        for fut in list(self._waiters.get(cid, ())):
            if not fut.done():
                fut.set_result(answer)

    async def _settle(self, cid: str, answer: dict[str, Any]) -> dict[str, Any]:
        won = self.store.set_answer(cid, answer)
        if won:
            kind = EV_IN_DOUBT if answer.get("outcome") == OUT_IN_DOUBT else EV_ANSWER
            self.store.add_event(cid, kind, {
                "code": answer.get("code"), "via": answer.get("via"),
                "outcome": answer.get("outcome"),
            })
        self._publish(cid, answer)
        return answer

    async def _drive(self, cid: str) -> None:
        rec = self.store.get(cid)
        if rec is None or rec.get("answer") is not None:
            return
        try:
            if rec.get("old_id") and rec["state"] in (
                ST_OLD_ACCEPTED, "OLD_TIMEOUT", "OLD_DISCONNECTED", ST_HANDOFFING,
            ):
                # Process restarted (or a record recovered from the log): the
                # original old socket is gone; reconcile by QUERY.
                await self._drive_recovered(cid, rec)
                return
            if self.mode == "new":
                await self._drive_new(cid, rec)
                return
            await self._drive_old(cid, rec)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — never leave a client hanging
            logger.exception("driver for %s failed", cid)
            await self._settle(cid, response(
                cid, outcome=OUT_IN_DOUBT, code=C_INTERNAL,
                message=f"proxy internal error: {type(exc).__name__}: {exc}",
                extra={"reconcile_id": cid},
            ))

    async def _drive_old(self, cid: str, rec: dict[str, Any]) -> None:
        session = OldSession(self.cfg, self.ledger, cid)
        runtime = CorrelationRuntime(session=session, handoff=asyncio.Event())
        self._runtime[cid] = runtime
        try:
            try:
                await session.submit(
                    rec["op"], rec.get("idempotency_key"), rec.get("args") or {}
                )
            except OldUnavailable as exc:
                # No ACCEPT was ever received -> the old backend holds no
                # accepted work for this request; a definite error is safe.
                self.store.add_event(cid, "OLD_SUBMIT_FAILED", {"error": str(exc)})
                await self._settle(cid, response(
                    cid, outcome=OUT_ERROR, code=C_OLD_UNAVAILABLE,
                    message=str(exc), via="old"))
                return

            rec["old_id"] = session.old_id
            self.store.set_old_accept(cid, session.old_id)
            self.store.add_event(cid, EV_OLD_ACCEPT, {"old_id": session.old_id})
            logger.info("corr %s accepted by old as %s", cid, session.old_id)

            if self.cutover_done:
                runtime.handoff.set()
            await self._race_old_terminal(cid, rec, session, runtime)
        finally:
            self._runtime.pop(cid, None)
            await session.aclose()

    async def _race_old_terminal(
        self,
        cid: str,
        rec: dict[str, Any],
        session: OldSession,
        runtime: CorrelationRuntime,
    ) -> None:
        """Race old RESULT / transport disconnect / timeout / cutover signal."""
        while True:
            # NOTE: session.terminal is a shared Future owned by OldSession's
            # reader task; we pass it directly to wait() and must NEVER cancel
            # it (cancelling would swallow the late RESULT).  Only the two
            # local waiter tasks (handoff signal, watchdog) are ours to cancel.
            handoff_wait = asyncio.create_task(runtime.handoff.wait())
            timeout_wait = asyncio.create_task(
                asyncio.sleep(self.cfg.old_result_timeout)
            )
            try:
                await asyncio.wait(
                    {session.terminal, handoff_wait, timeout_wait},
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                for task in (handoff_wait, timeout_wait):
                    if not task.done():
                        task.cancel()

            # 1) A real backend terminal always has precedence: the second
            #    confirmation beat the switch or the timer.
            if session.terminal is not None and session.terminal.done():
                terminal = session.terminal.result()
                if terminal.kind == "terminal":
                    await self._answer_from_old_terminal(cid, session, terminal.msg)
                    return
                await self._handle_old_fault(
                    cid, rec, session, reason="disconnect", detail=terminal.msg
                )
                return

            # 2) Cutover/handoff requested while the old request is still pending.
            if runtime.handoff.is_set():
                decision = self._classify_rec(rec, session.old_id)
                self.store.update(
                    cid, ST_HANDOFFING, strategy=self.strategy,
                    decision_kind=decision.kind.value,
                    decision_reasons=decision.reasons,
                    cutover_at=time.time(),
                )
                self.store.add_event(cid, EV_HANDOFF_DECISION, {
                    "trigger": "cutover", "kind": decision.kind.value,
                    "safe": decision.safe, "reasons": decision.reasons,
                })
                if not decision.safe:
                    # Not in the cross-version set: stay on the old leg.
                    self.store.update(cid, ST_OLD_ACCEPTED)
                    runtime.handoff.clear()
                    continue
                await self._handoff_to_new(cid, rec, session, decision, trigger="cutover")
                return

            # 3) The result watchdog expired with no terminal and no signal.
            await session.aclose()
            self.store.update(cid, "OLD_TIMEOUT")
            # The single OLD_TIMEOUT event is recorded by _handle_old_fault
            # together with the routing decision (or in_doubt settlement).
            await self._handle_old_fault(
                cid, rec, session, reason="timeout",
                detail={"timeout_s": self.cfg.old_result_timeout},
            )
            return

    # ------------------------------------------------------------------ answers

    @staticmethod
    def _old_answer(cid: str, old_id: str | None, msg: dict[str, Any], *, via: str) -> dict[str, Any]:
        is_ok = msg.get("outcome") == OUT_OK
        return response(
            cid,
            outcome=OUT_OK if is_ok else OUT_ERROR,
            code=C_OK_OLD if is_ok else C_ERR_OLD,
            message=msg.get("message", ""),
            data=msg.get("data"),
            via=via,
            old_id=old_id or msg.get("old_id"),
        )

    async def _answer_from_old_terminal(
        self, cid: str, session: OldSession, msg: dict[str, Any]
    ) -> None:
        self.store.update(cid, ST_OLD_TERMINAL, old_terminal_json=msg)
        self.store.add_event(cid, EV_OLD_TERMINAL, {
            "old_id": session.old_id, "outcome": msg.get("outcome"),
            "code": msg.get("code"),
        })
        await session.aclose()
        await self._settle(cid, self._old_answer(cid, session.old_id, msg, via="old"))

    async def _answer_from_new(
        self, cid: str, rec: dict[str, Any], final: dict[str, Any], *, via: str
    ) -> None:
        is_ok = final.get("outcome") == OUT_OK
        if is_ok:
            code = C_OK_RESUME if via == "new-resume" else (
                C_OK_HANDOFF if via == "new-handoff" else C_OK_NEW
            )
        else:
            code = C_ERR_NEW
        answer = response(
            cid,
            outcome=OUT_OK if is_ok else OUT_ERROR,
            code=code,
            message=final.get("message", ""),
            data=final.get("data"),
            via=via,
            old_id=rec.get("old_id"),
            new_id=final.get("new_id"),
        )
        self.store.update(cid, ST_NEW_DONE, new_id=final.get("new_id"),
                          new_terminal_json=final)
        self.store.add_event(cid, EV_NEW_FINAL, {
            "new_id": final.get("new_id"), "outcome": final.get("outcome"),
            "via": via,
        })
        await self._settle(cid, answer)

    # ------------------------------------------------------------------ faults

    def _classify_rec(self, rec: dict[str, Any], old_id: str | None) -> Any:
        return classify(
            op=rec["op"],
            idempotency_key=rec.get("idempotency_key"),
            old_id=old_id or rec.get("old_id"),
            args=rec.get("args") or {},
            config=CutoverConfig(
                strategy=self.strategy,
                shared_idempotency_namespace=self.cfg.shared_idempotency_namespace,
                allow_resume=self.cfg.allow_resume,
            ),
        )

    async def _handle_old_fault(
        self,
        cid: str,
        rec: dict[str, Any],
        session: OldSession,
        *,
        reason: str,  # "timeout" | "disconnect"
        detail: dict[str, Any],
    ) -> None:
        decision = self._classify_rec(rec, session.old_id)
        self.store.add_event(cid, EV_OLD_TIMEOUT if reason == "timeout" else EV_OLD_DISCONNECT,
                             detail)
        # Under the auto policy a safe request can be continued on the new
        # generation even when the old leg failed after ACCEPT.  Drain policy
        # (or a drain-only classification) never converts.
        if decision.safe and self.strategy == "auto":
            self.store.update(
                cid, ST_HANDOFFING, strategy=self.strategy,
                decision_kind=decision.kind.value,
                decision_reasons=decision.reasons,
            )
            self.store.add_event(cid, EV_HANDOFF_DECISION, {
                "trigger": reason, "kind": decision.kind.value,
                "safe": True, "reasons": decision.reasons,
            })
            await self._handoff_to_new(cid, rec, session, decision, trigger=reason)
            return

        code = C_OLD_TIMEOUT_DOUBT if reason == "timeout" else C_OLD_DISCONNECT_DOUBT
        answer = response(
            cid, outcome=OUT_IN_DOUBT, code=code,
            message=(
                "旧后端已确认接受但未返回第二次终态（"
                + ("代理等待超时" if reason == "timeout" else "连接断线")
                + "）；该请求不属于可安全跨版本续接集合，真实结果未知。"
                "对应关系已持久化，代理将继续向旧后端对账；可用 STATUS_REQ 凭此 id 查询。"
            ),
            via="in-doubt", old_id=session.old_id,
            extra={"reconcile_id": cid, "fault": reason, "fault_detail": detail},
        )
        self.store.set_reconcile(cid, RC_PENDING)
        await self._settle(cid, answer)
        if session.old_id:
            self._spawn_reconcile(cid, session.old_id)

    async def _handoff_to_new(
        self,
        cid: str,
        rec: dict[str, Any],
        session: OldSession,
        decision: Any,
        *,
        trigger: str,
    ) -> None:
        self.store.add_event(cid, EV_HANDOFF_DETACH, {
            "old_id": session.old_id, "trigger": trigger, "kind": decision.kind.value,
        })
        # Release the old request-scoped connection before opening the new one
        # so a transfer swaps one connection for another rather than doubling.
        await session.detach()
        tag = "new-handoff" if decision.kind == ConvertKind.REISSUE.value else "new-resume"
        try:
            final = await new_call(self.cfg, self.ledger, cid, rec, decision, tag=tag)
        except NewCallError as exc:
            logger.warning("handoff %s -> new failed: %s", cid, exc)
            self.store.add_event(cid, "HANDOFF_NEW_CALL_FAILED", {"error": str(exc), "kind": exc.kind})
            self.store.set_reconcile(cid, RC_PENDING)
            await self._settle(cid, response(
                cid, outcome=OUT_IN_DOUBT, code=C_HANDOFF_FAILED_DOUBT,
                message=f"主动转接新后端失败（{exc.kind}），旧链路已释放；结果未知，"
                        "已持久化对应关系并继续对账，可用 STATUS_REQ 查询",
                via="in-doubt", old_id=session.old_id,
                extra={"reconcile_id": cid},
            ))
            if session.old_id:
                self._spawn_reconcile(cid, session.old_id)
            return

        via = "new-resume" if decision.kind == ConvertKind.RESUME.value else "new-handoff"
        await self._answer_from_new(cid, rec, final, via=via)
        if self.cfg.reconcile_after_handoff and session.old_id:
            self._spawn_reconcile(cid, session.old_id)

    async def _drive_new(self, cid: str, rec: dict[str, Any]) -> None:
        """Post-cutover / direct new-generation path (one FINAL)."""
        self.store.update(cid, "NEW_SUBMITTING")
        for attempt in range(2):
            try:
                final = await new_call(self.cfg, self.ledger, cid, rec, None, tag="new-direct")
                await self._answer_from_new(cid, rec, final, via="new")
                return
            except NewCallError as exc:
                if attempt == 0 and rec.get("idempotency_key"):
                    # Safe retry: the new stub dedupes on the idempotency key.
                    self.store.add_event(cid, "NEW_CALL_RETRY",
                                         {"attempt": 1, "error": str(exc)})
                    await asyncio.sleep(0.02)
                    continue
                code = C_NEW_TIMEOUT_DOUBT if exc.kind == "timeout" else C_NEW_DISCONNECT_DOUBT
                await self._settle(cid, response(
                    cid, outcome=OUT_IN_DOUBT, code=code,
                    message="新后端只回一次终态，但本次 CALL 未收到 FINAL；"
                            "调用可能已执行，结果未知，已持久化该请求",
                    via="in-doubt", extra={"reconcile_id": cid},
                ))
                return

    # ------------------------------------------------------------------ reconcile / recovery

    def _spawn_reconcile(self, cid: str, old_id: str) -> None:
        task = asyncio.create_task(self._reconcile_old(cid, old_id), name=f"reconcile-{cid}")
        self._reconcile_tasks.add(task)
        task.add_done_callback(self._reconcile_tasks.discard)

    async def _reconcile_old(self, cid: str, old_id: str) -> None:
        """Poll the old backend by old_id and record its terminal state.

        This is the path that handles a backend terminal arriving *after* the
        proxy stopped waiting on the submit socket (handoff detach, timeout or
        disconnect).  It never overwrites an answer already sent to a client.
        Polling uses exponential backoff with a wall-clock deadline so a slow
        old tail does not create a connection storm.
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.cfg.reconcile_deadline_s
        delay = self.cfg.reconcile_interval
        for attempt in range(self.cfg.reconcile_max_attempts):
            if loop.time() >= deadline:
                break
            await asyncio.sleep(delay)
            state = await old_query_status(self.cfg, self.ledger, old_id, cid=cid)
            if state is None:
                delay = min(delay * 1.5, self.cfg.reconcile_max_delay)
                continue
            st = state.get("state")
            if st == "done":
                result = state.get("result") or {}
                self.store.set_reconcile(cid, RC_DONE, result=result)
                self.store.add_event(cid, EV_LATE_TERMINAL, {
                    "old_id": old_id, "source": "QUERY", "attempt": attempt + 1,
                    "outcome": result.get("outcome"), "code": result.get("code"),
                })
                return
            if st == "lost":
                self.store.set_reconcile(cid, RC_LOST)
                self.store.add_event(cid, EV_OLD_LOST, {"old_id": old_id})
                return
            # Still accepted: back off and poll again.
            delay = min(delay * 1.5, self.cfg.reconcile_max_delay)
        self.store.set_reconcile(cid, RC_PENDING)
        self.store.add_event(cid, "RECONCILE_EXHAUSTED", {"old_id": old_id})

    async def recover(self) -> None:
        """Re-attach persisted correlations after a proxy (re)start."""
        rows = self.store.list_for_recovery()
        if not rows:
            return
        logger.info("recovery: %d unfinished/in-doubt correlations", len(rows))
        for rec in rows:
            cid = rec["client_id"]
            if rec.get("answer") is not None:
                # Explicit in_doubt was already delivered; resume reconciliation.
                if rec.get("old_id") and rec.get("reconcile_state") in (RC_PENDING, "none"):
                    self._spawn_reconcile(cid, rec["old_id"])
                continue
            self.store.add_event(cid, EV_RECOVERY,
                                 {"state": rec["state"], "old_id": rec.get("old_id")})
            self._ensure_driver(cid)

    async def _drive_recovered(self, cid: str, rec: dict[str, Any]) -> None:
        """Settle an answer-less correlation whose old socket died with the proxy."""
        old_id = rec.get("old_id")
        if not old_id:
            # No first confirmation was persisted; re-drive from the routing mode.
            if self.mode == "new":
                await self._drive_new(cid, rec)
            else:
                await self._drive_old(cid, rec)
            return

        if rec.get("reconcile") is not None and rec.get("reconcile_state") == RC_DONE:
            await self._settle(cid, self._old_answer(
                cid, old_id, rec["reconcile"], via="old-recovery"))
            return

        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.cfg.reconcile_deadline_s
        delay = self.cfg.reconcile_interval
        for attempt in range(self.cfg.reconcile_max_attempts):
            if loop.time() >= deadline:
                break
            await asyncio.sleep(delay)
            state = await old_query_status(self.cfg, self.ledger, old_id, cid=cid)
            if state is None:
                delay = min(delay * 1.5, self.cfg.reconcile_max_delay)
                continue
            st = state.get("state")
            if st == "done":
                result = state.get("result") or {}
                self.store.set_reconcile(cid, RC_DONE, result=result)
                self.store.add_event(cid, EV_LATE_TERMINAL,
                                     {"old_id": old_id, "source": "RECOVERY_QUERY",
                                      "attempt": attempt + 1})
                await self._settle(cid, self._old_answer(cid, old_id, result, via="old-recovery"))
                return
            if st == "lost":
                self.store.set_reconcile(cid, RC_LOST)
                self.store.add_event(cid, EV_OLD_LOST, {"old_id": old_id, "source": "recovery"})
                await self._settle(cid, response(
                    cid, outcome=OUT_IN_DOUBT, code=C_OLD_DISCONNECT_DOUBT,
                    message="代理重启后旧后端作业状态为 lost，无法确认结果",
                    via="in-doubt", old_id=old_id, extra={"reconcile_id": cid}))
                return
            delay = min(delay * 1.5, self.cfg.reconcile_max_delay)
        await self._settle(cid, response(
            cid, outcome=OUT_IN_DOUBT, code=C_OLD_TIMEOUT_DOUBT,
            message="代理重启后对账超时，旧请求结果仍未知",
            via="in-doubt", old_id=old_id, extra={"reconcile_id": cid}))

    # ------------------------------------------------------------------ cutover

    def cutover_plan(self, strategy: str | None = None) -> dict[str, Any]:
        strat = strategy or self.cfg.strategy
        config = CutoverConfig(
            strategy=strat,
            shared_idempotency_namespace=self.cfg.shared_idempotency_namespace,
            allow_resume=self.cfg.allow_resume,
        )
        accepted = self.store.list_by_state(ST_OLD_ACCEPTED)
        buckets = partition_resumable(accepted, config)
        items: list[dict[str, Any]] = []
        for kind in (ConvertKind.REISSUE.value, ConvertKind.RESUME.value, ConvertKind.DRAIN.value):
            for rec in buckets[kind]:
                items.append({
                    "client_id": rec["client_id"],
                    "op": rec["op"],
                    "old_id": rec.get("old_id"),
                    "idempotency_key": rec.get("idempotency_key"),
                    "kind": kind,
                    "reasons": rec["_decision"].reasons,
                })
        return {
            "strategy": strat,
            "total_accepted": len(accepted),
            "reissue": len(buckets[ConvertKind.REISSUE.value]),
            "resume": len(buckets[ConvertKind.RESUME.value]),
            "drain_only": len(buckets[ConvertKind.DRAIN.value]),
            "items": items,
        }

    async def cutover(self, strategy: str | None = None) -> dict[str, Any]:
        """Flip to the new generation and signal the accepted-but-pending set."""
        if self.cutover_done:
            return {"already": True, **(self.plan or {})}
        self.cutover_done = True
        self.strategy = strategy or self.cfg.strategy
        self.mode = "new"  # all *new* requests route to the new backend
        self.store.set_meta("cutover_at", str(time.time()))
        self.store.set_meta("cutover_strategy", self.strategy)

        plan = self.cutover_plan(self.strategy)
        self.plan = plan
        logger.info(
            "cutover strategy=%s accepted=%d reissue=%d resume=%d drain_only=%d",
            self.strategy, plan["total_accepted"], plan["reissue"],
            plan["resume"], plan["drain_only"],
        )
        for cid, runtime in list(self._runtime.items()):
            self.store.add_event(cid, EV_CUTOVER, {"strategy": self.strategy})
            runtime.handoff.set()
        return plan
