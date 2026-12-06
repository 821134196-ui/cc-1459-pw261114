"""Proxy restart recovery against a real SQLite file and a still-running old stub.

The first proxy accepts the request from the old backend and persists the
``client_id <-> old_id`` mapping; we then close the proxy (simulating a restart;
its in-memory old socket dies with it) and start a second proxy on the same
database file.  Recovery must QUERY the old backend by old_id (never re-submit),
settle the correlation from the late terminal, and a client retry with the same
id must replay the persisted recovered answer.
"""
from __future__ import annotations

import asyncio
import unittest

from bridge.client import send_request, send_status
from bridge.old_backend import OldStep
from bridge.protocol import C_OK_OLD
from bridge.proxy import Proxy, ProxyConfig
from tests._stack import AsyncTestCase, start_stack


class RestartRecoveryTests(AsyncTestCase):
    async def test_recovery_via_query_then_persisted_replay(self) -> None:
        stack = await start_stack(
            old_script={"restart-key": OldStep(
                accept_delay=0.01, complete_after=0.35,
                data={"old_seq": 99, "note": "survives restart"})},
            cfg_overrides={"old_result_timeout": 5.0},
        )
        try:
            client_task = asyncio.create_task(send_request(
                "127.0.0.1", stack.front_port, "c-restart-1", "query.get",
                {"seq": 1}, idempotency_key="restart-key", timeout=10,
            ))
            await stack.proxy.wait_accepted(1, timeout=5)
            old_id = stack.proxy.store.get("c-restart-1")["old_id"]
            self.assertTrue(old_id and old_id.startswith("old-"))

            # Kill proxy A exactly after the first confirmation is durable.
            await stack.proxy.aclose()
            try:
                await asyncio.wait_for(client_task, timeout=3)
            except Exception:  # noqa: BLE001 — client sees the front connection close
                pass

            # Proxy B is a fresh process-equivalent: new runtime, same DB file,
            # same scripted backends still listening on their ports.
            cfg_b = ProxyConfig(
                host="127.0.0.1", port=0,
                old_host="127.0.0.1", new_host="127.0.0.1",
                old_port=stack.old_port, new_port=stack.new_port,
                db_path=str(stack.db_path),
                recover_on_start=True,
                old_result_timeout=5.0,
                front_wait_timeout=10.0,
                reconcile_interval=0.01,
                reconcile_max_delay=0.05,
                reconcile_deadline_s=3.0,
            )
            proxy_b = Proxy(cfg_b)
            port_b = await proxy_b.start()
            stack.proxy = proxy_b  # so the shared Stack cleanup closes B

            answer = None
            for _ in range(250):  # up to 5s for the scripted old tail
                rec = proxy_b.store.get("c-restart-1")
                if rec is not None and rec.get("answer") is not None:
                    answer = rec["answer"]
                    break
                await asyncio.sleep(0.02)
            self.assertIsNotNone(answer, "restart recovery never settled the correlation")
            self.assertEqual(answer["outcome"], "ok")
            self.assertEqual(answer["code"], C_OK_OLD)
            self.assertEqual(answer["via"], "old-recovery")
            self.assertEqual(answer["old_req_id"], old_id)
            self.assertEqual(answer["data"]["note"], "survives restart")

            # Recovery used QUERY only: the old backend has exactly one accepted job.
            self.assertEqual(stack.old.accepted_count(), 1)

            # A client retry with the same request id gets the persisted answer.
            replay = await send_request(
                "127.0.0.1", port_b, "c-restart-1", "query.get",
                {"seq": 1}, idempotency_key="restart-key", timeout=5,
            )
            self.assertEqual(replay["code"], C_OK_OLD)
            self.assertEqual(replay["via"], "old-recovery")
            self.assertEqual(replay["old_req_id"], old_id)

            status = await send_status("127.0.0.1", port_b, "c-restart-1", timeout=5)
            self.assertEqual(status["status"], "answered")
            self.assertEqual(status["answer"]["old_req_id"], old_id)

            kinds = [e["kind"] for e in proxy_b.store.events("c-restart-1")]
            self.assertIn("RECOVERY", kinds)
            self.assertIn("OLD_LATE_TERMINAL", kinds)
            self.assertIn("ANSWERED", kinds)
        finally:
            await stack.aclose()


if __name__ == "__main__":
    unittest.main()
