"""The three outcome classes must be handled as distinct paths.

* proxy-side result timeout  -> OLD_SECOND_CONFIRM_TIMEOUT (+ auto rescue if safe);
* transport disconnect      -> OLD_CONNECTION_DISCONNECTED (+ auto rescue if safe);
* a real backend terminal   -> the old RESULT, including a business error, is the
  authoritative answer and is never conflated with a fault;
* unsafe requests get an explicit in_doubt result plus a persistent reconcile
  handle, and a later late terminal is recorded separately without overwriting
  the delivered answer.
"""
from __future__ import annotations

import asyncio
import unittest

from bridge.client import send_request, send_status
from bridge.protocol import (
    C_ERR_OLD,
    C_OK_HANDOFF,
    C_OLD_DISCONNECT_DOUBT,
    C_OLD_TIMEOUT_DOUBT,
    OUT_IN_DOUBT,
)
from bridge.scenarios import fault_demo_seeds
from bridge.store import (
    EV_OLD_DISCONNECT,
    EV_OLD_TIMEOUT,
    RC_DONE,
    RC_LOST,
    ST_IN_DOUBT,
)
from tests._stack import AsyncTestCase, start_stack


class FaultSeparationTests(AsyncTestCase):
    async def test_demo_fault_trio_timeout_rescue_disconnect_rescue_lost_unsafe(self) -> None:
        seeds = fault_demo_seeds()
        old_script = {s.key: s.old for s in seeds}
        new_script = {s.key: s.new for s in seeds}
        stack = await start_stack(
            old_script=old_script,
            new_script=new_script,
            cfg_overrides={"old_result_timeout": 0.12},
        )
        try:
            tasks = [
                asyncio.create_task(send_request(
                    "127.0.0.1", stack.front_port, s.cid, s.op, s.args,
                    idempotency_key=s.key, timeout=10))
                for s in seeds
            ]
            responses = await asyncio.gather(*tasks, return_exceptions=True)
            await stack.proxy.drain_background(timeout=5)

            by_cid = {s.cid: r for s, r in zip(seeds, responses)}
            for cid, resp in by_cid.items():
                self.assertNotIsInstance(resp, Exception, f"{cid} raised {resp!r}")

            # 0: safe read whose second confirmation is too late -> timeout path
            #    then automatic handoff to the new backend.
            t0 = by_cid["c-fault-timeout"]
            self.assertEqual(t0["outcome"], "ok")
            self.assertEqual(t0["code"], C_OK_HANDOFF)
            self.assertEqual(t0["via"], "new-handoff")
            kinds0 = [e["kind"] for e in stack.proxy.store.events("c-fault-timeout")]
            self.assertIn(EV_OLD_TIMEOUT, kinds0)
            self.assertIn("HANDOFF_DECISION", kinds0)
            self.assertIn("OLD_LATE_TERMINAL", kinds0)  # old job later found via QUERY
            rec0 = stack.proxy.store.get("c-fault-timeout")
            self.assertEqual(rec0["reconcile_state"], RC_DONE)
            self.assertEqual(rec0["reconcile"]["code"], "OLD_OK")

            # 1: safe report render, old connection drops (FIN) after ACCEPT but
            #    the job survives -> disconnect path -> auto handoff; reconcile
            #    later retrieves the late RESULT out of band.
            t1 = by_cid["c-fault-disconnect-safe"]
            self.assertEqual(t1["outcome"], "ok")
            self.assertEqual(t1["code"], C_OK_HANDOFF)
            self.assertEqual(t1["via"], "new-handoff")
            kinds1 = [e["kind"] for e in stack.proxy.store.events("c-fault-disconnect-safe")]
            self.assertIn(EV_OLD_DISCONNECT, kinds1)
            self.assertIn("HANDOFF_DECISION", kinds1)
            rec1 = stack.proxy.store.get("c-fault-disconnect-safe")
            self.assertEqual(rec1["reconcile_state"], RC_DONE)

            # 2: non-idempotent charge + connection drop + backend job lost ->
            #    definite in_doubt (never a guessed success), reconcile -> lost.
            t2 = by_cid["c-fault-lost-unsafe"]
            self.assertEqual(t2["outcome"], OUT_IN_DOUBT)
            self.assertEqual(t2["code"], C_OLD_DISCONNECT_DOUBT)
            self.assertEqual(t2["reconcile_id"], "c-fault-lost-unsafe")
            self.assertIn("未知", t2["message"])
            rec2 = stack.proxy.store.get("c-fault-lost-unsafe")
            self.assertEqual(rec2["state"], ST_IN_DOUBT)
            self.assertEqual(rec2["reconcile_state"], RC_LOST)
            kinds2 = [e["kind"] for e in stack.proxy.store.events("c-fault-lost-unsafe")]
            self.assertIn("OLD_LOST", kinds2)

            # STATUS_REQ exposes the persisted explicit result and reconcile state.
            status2 = await send_status(
                "127.0.0.1", stack.front_port, "c-fault-lost-unsafe", timeout=5)
            self.assertEqual(status2["status"], "in_doubt")
            self.assertEqual(status2["answer"]["code"], C_OLD_DISCONNECT_DOUBT)
            self.assertEqual(status2["reconcile_state"], RC_LOST)

            status0 = await send_status(
                "127.0.0.1", stack.front_port, "c-fault-timeout", timeout=5)
            self.assertEqual(status0["status"], "answered")
            self.assertEqual(status0["answer"]["code"], C_OK_HANDOFF)
        finally:
            await stack.aclose()

    async def test_business_error_terminal_is_an_answer_not_a_fault(self) -> None:
        from bridge.old_backend import OldStep

        stack = await start_stack(
            old_script={"biz-err-key": OldStep(
                accept_delay=0.005, complete_after=0.03,
                outcome="error", code="OLD_BIZ_FAILED",
                message="业务终态：余额不足", data={"reason": "insufficient"})},
        )
        try:
            resp = await send_request(
                "127.0.0.1", stack.front_port, "c-biz-error", "payment.charge",
                {"amount": 1}, idempotency_key="biz-err-key", timeout=5,
            )
            # A genuine backend terminal (even a business failure) is delivered
            # as the authoritative old answer; no timeout/disconnect path.
            self.assertEqual(resp["outcome"], "error")
            self.assertEqual(resp["code"], C_ERR_OLD)
            self.assertEqual(resp["via"], "old")
            self.assertIn("余额不足", resp["message"])
            kinds = [e["kind"] for e in stack.proxy.store.events("c-biz-error")]
            self.assertIn("OLD_TERMINAL", kinds)
            self.assertNotIn(EV_OLD_TIMEOUT, kinds)
            self.assertNotIn(EV_OLD_DISCONNECT, kinds)
            rec = stack.proxy.store.get("c-biz-error")
            self.assertEqual(rec["reconcile_state"], "none")
            self.assertEqual(rec["old_terminal"]["code"], "OLD_BIZ_FAILED")
        finally:
            await stack.aclose()

    async def test_unsafe_timeout_returns_in_doubt_and_late_terminal_does_not_overwrite(self) -> None:
        from bridge.old_backend import OldStep

        stack = await start_stack(
            old_script={"to-unsafe-key": OldStep(
                accept_delay=0.005, complete_after=0.25,
                outcome="ok", code="OLD_OK_LATE", data={"late": True})},
            cfg_overrides={"strategy": "drain", "old_result_timeout": 0.08},
        )
        try:
            resp = await send_request(
                "127.0.0.1", stack.front_port, "c-to-unsafe", "payment.charge",
                {"amount": 500}, idempotency_key="to-unsafe-key", timeout=5,
            )
            self.assertEqual(resp["outcome"], OUT_IN_DOUBT)
            self.assertEqual(resp["code"], C_OLD_TIMEOUT_DOUBT)
            self.assertEqual(resp["reconcile_id"], "c-to-unsafe")

            # Let the background reconciler observe the late old terminal.
            await stack.proxy.drain_background(timeout=5)

            rec = stack.proxy.store.get("c-to-unsafe")
            self.assertEqual(rec["state"], ST_IN_DOUBT)
            # The delivered answer is frozen as in_doubt (CAS settlement)...
            self.assertEqual(rec["answer"]["code"], C_OLD_TIMEOUT_DOUBT)
            # ...while reconciliation separately records the real late terminal.
            self.assertEqual(rec["reconcile_state"], RC_DONE)
            self.assertEqual(rec["reconcile"]["code"], "OLD_OK_LATE")
            kinds = [e["kind"] for e in stack.proxy.store.events("c-to-unsafe")]
            self.assertIn(EV_OLD_TIMEOUT, kinds)
            self.assertIn("OLD_LATE_TERMINAL", kinds)

            status = await send_status(
                "127.0.0.1", stack.front_port, "c-to-unsafe", timeout=5)
            self.assertEqual(status["status"], "in_doubt")
            self.assertEqual(status["answer"]["code"], C_OLD_TIMEOUT_DOUBT)
            self.assertEqual(status["reconcile_state"], RC_DONE)
        finally:
            await stack.aclose()

    async def test_new_backend_timeout_returns_explicit_in_doubt(self) -> None:
        from bridge.new_backend import NewStep

        stack = await start_stack(
            new_script={"new-slow-key": NewStep(delay=5.0)},  # never within call timeout
            cfg_overrides={"start_mode": "new", "new_call_timeout": 0.08},
        )
        try:
            resp = await send_request(
                "127.0.0.1", stack.front_port, "c-new-timeout", "query.get",
                {}, idempotency_key="new-slow-key", timeout=5,
            )
            # query.get is safe but the NEW call itself timed out after the
            # retry attempt (no key retry? it HAS a key -> one retry after 0.02,
            # each call times out at 0.08 -> total ~0.18).
            self.assertEqual(resp["outcome"], OUT_IN_DOUBT)
            self.assertIn(resp["code"], ("NEW_FINAL_TIMEOUT", "NEW_CONNECTION_DISCONNECTED"))
        finally:
            await stack.aclose()


if __name__ == "__main__":
    unittest.main()
