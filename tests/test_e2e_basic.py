"""End-to-end happy paths: old two-confirmation, new one-shot, replays, bad frames."""
from __future__ import annotations

import json
import struct
import unittest

from bridge.client import send_request
from bridge.old_backend import OldStep
from bridge.protocol import (
    C_BAD_REQUEST,
    C_OK_NEW,
    C_OK_OLD,
)
from bridge.store import EV_ANSWER, EV_OLD_ACCEPT, EV_OLD_TERMINAL
from tests._stack import AsyncTestCase, start_stack


class OldGenerationHappyPathTests(AsyncTestCase):
    async def test_old_two_confirmation_answer_and_persisted_mapping(self) -> None:
        stack = await start_stack(
            old_script={"k-old-1": OldStep(
                accept_delay=0.005, complete_after=0.03,
                data={"hello": "old-world", "n": 7})},
        )
        try:
            resp = await send_request(
                "127.0.0.1", stack.front_port, "c-old-1", "query.get",
                {"q": "select", "n": 1}, idempotency_key="k-old-1", timeout=5,
            )
            self.assertEqual(resp["outcome"], "ok")
            self.assertEqual(resp["code"], C_OK_OLD)
            self.assertEqual(resp["via"], "old")
            self.assertTrue(resp["old_req_id"].startswith("old-"))
            self.assertEqual(resp["data"]["hello"], "old-world")
            self.assertEqual(resp["data"]["n"], 7)

            rec = stack.proxy.store.get("c-old-1")
            self.assertEqual(rec["state"], "ANSWERED")
            self.assertEqual(rec["old_id"], resp["old_req_id"])
            self.assertEqual(rec["answer"]["code"], C_OK_OLD)

            kinds = [e["kind"] for e in stack.proxy.store.events("c-old-1")]
            self.assertIn("RECEIVED", kinds)
            self.assertLess(kinds.index(EV_OLD_ACCEPT), kinds.index(EV_OLD_TERMINAL))
            self.assertLess(kinds.index(EV_OLD_TERMINAL), kinds.index(EV_ANSWER))
            self.assertEqual(stack.old.accepted_count(), 1)
        finally:
            await stack.aclose()

    async def test_same_client_id_replays_persisted_answer_without_backend_call(self) -> None:
        stack = await start_stack(
            old_script={"k-replay": OldStep(accept_delay=0.005, complete_after=0.02)},
        )
        try:
            kwargs = dict(host="127.0.0.1", port=stack.front_port, request_id="c-replay",
                          op="query.get", args={"x": 1}, idempotency_key="k-replay", timeout=5)
            first = await send_request(**kwargs)
            second = await send_request(**kwargs)
            self.assertEqual(first["old_req_id"], second["old_req_id"])
            self.assertEqual(second["code"], C_OK_OLD)
            # Only one old job / SUBMIT ever happened for this client id.
            self.assertEqual(stack.old.accepted_count(), 1)
            kinds = [e["kind"] for e in stack.proxy.store.events("c-replay")]
            self.assertIn("REQUEST_RETRY", kinds)
        finally:
            await stack.aclose()


class NewGenerationDirectTests(AsyncTestCase):
    async def test_new_direct_single_final(self) -> None:
        from bridge.new_backend import NewStep

        stack = await start_stack(
            new_script={"k-new-1": NewStep(delay=0.01, data={"processed": "v2"})},
            cfg_overrides={"start_mode": "new"},
        )
        try:
            resp = await send_request(
                "127.0.0.1", stack.front_port, "c-new-1", "query.get",
                {"q": 2}, idempotency_key="k-new-1", timeout=5,
            )
            self.assertEqual(resp["outcome"], "ok")
            self.assertEqual(resp["code"], C_OK_NEW)
            self.assertEqual(resp["via"], "new")
            self.assertTrue(resp["new_req_id"].startswith("new-"))
            self.assertEqual(resp["data"]["processed"], "v2")
            self.assertEqual(len(stack.new.calls), 1)
            rec = stack.proxy.store.get("c-new-1")
            self.assertEqual(rec["state"], "ANSWERED")
            self.assertEqual(rec["new_id"], resp["new_req_id"])
        finally:
            await stack.aclose()

    async def test_new_backend_dedups_shared_idempotency_key_across_client_ids(self) -> None:
        from bridge.new_backend import NewStep

        stack = await start_stack(
            new_script={"shared-k": NewStep(delay=0.02)},
            cfg_overrides={"start_mode": "new"},
        )
        try:
            # Sequential replays with the same key (the first FINAL is cached
            # by the new stub's dedup table; a concurrent in-flight duplicate
            # is a different backend behaviour and not part of this contract).
            kwargs = dict(host="127.0.0.1", port=stack.front_port,
                          op="order.create", args={"seq": 1},
                          idempotency_key="shared-k", timeout=5)
            first = await send_request(request_id="c-dedup-0", **kwargs)
            second = await send_request(request_id="c-dedup-1", **kwargs)
            self.assertTrue(first["outcome"] == "ok" and second["outcome"] == "ok")
            self.assertEqual(first["new_req_id"], second["new_req_id"])
            self.assertEqual(len(stack.new.calls), 2)
            self.assertTrue(stack.new.calls[0]["dedup_hit"] is False)
            self.assertTrue(stack.new.calls[1]["dedup_hit"] is True)
        finally:
            await stack.aclose()


class FrontProtocolValidationTests(AsyncTestCase):
    async def test_missing_id_and_op_returns_bad_request(self) -> None:
        from tests._stack import raw_frame_exchange

        stack = await start_stack()
        try:
            reply = await raw_frame_exchange(
                stack.front_port, [{"type": "REQ", "args": {}}]
            )
            self.assertEqual(reply["type"], "RESP")
            self.assertEqual(reply["outcome"], "error")
            self.assertEqual(reply["code"], C_BAD_REQUEST)

            reply2 = await raw_frame_exchange(
                stack.front_port, [{"type": "REQ", "id": "c-x"}]  # no op
            )
            self.assertEqual(reply2["code"], C_BAD_REQUEST)
        finally:
            await stack.aclose()

    async def test_unknown_frame_type_returns_bad_request(self) -> None:
        from tests._stack import raw_frame_exchange

        stack = await start_stack()
        try:
            reply = await raw_frame_exchange(
                stack.front_port, [{"type": "BOGUS", "id": "c-y"}]
            )
            self.assertEqual(reply["code"], C_BAD_REQUEST)
        finally:
            await stack.aclose()

    async def test_malformed_json_frame_returns_bad_request(self) -> None:
        from tests._stack import raw_bytes_exchange

        stack = await start_stack()
        try:
            body = b"{not valid json"
            raw = struct.pack(">I", len(body)) + body
            data = await raw_bytes_exchange(stack.front_port, raw)
            # The proxy answers with a length-prefixed RESP before closing.
            self.assertGreaterEqual(len(data), 4)
            (length,) = struct.unpack(">I", data[:4])
            msg = json.loads(data[4:4 + length].decode("utf-8"))
            self.assertEqual(msg["code"], C_BAD_REQUEST)
        finally:
            await stack.aclose()

    async def test_status_unknown_id(self) -> None:
        from bridge.client import send_status

        stack = await start_stack()
        try:
            status = await send_status("127.0.0.1", stack.front_port, "never-existed", timeout=5)
            self.assertEqual(status["status"], "unknown")
        finally:
            await stack.aclose()


if __name__ == "__main__":
    unittest.main()
