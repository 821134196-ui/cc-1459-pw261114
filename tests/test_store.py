"""SQLite persistence, CAS settlement, event log and restart reopen tests."""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from bridge.store import (
    RC_DONE,
    RC_PENDING,
    ST_ANSWERED,
    ST_IN_DOUBT,
    ST_OLD_ACCEPTED,
    Store,
)


class StoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="genbridge-store-"))
        self.db = self.tmp / "corr.db"
        self.store = Store(str(self.db))

    def tearDown(self) -> None:
        self.store.close()

    def test_insert_get_and_conflict_keeps_original(self) -> None:
        row = self.store.insert_request(
            "c1", op="query.get", args={"a": 1, "中文": ["x", 2]},
            idempotency_key="k1", client_addr="127.0.0.1:1",
        )
        self.assertEqual(row["client_id"], "c1")
        self.assertEqual(row["state"], "RECEIVED")
        self.assertEqual(row["args"], {"a": 1, "中文": ["x", 2]})
        self.assertEqual(row["idempotency_key"], "k1")

        # Re-insert with different payload: ON CONFLICT DO NOTHING -> original.
        again = self.store.insert_request(
            "c1", op="payment.charge", args={"different": True},
            idempotency_key="k2",
        )
        self.assertEqual(again["op"], "query.get")
        self.assertEqual(again["args"], {"a": 1, "中文": ["x", 2]})
        self.assertEqual(again["idempotency_key"], "k1")

        self.assertIsNone(self.store.get("missing"))

    def test_set_old_accept_and_json_list_field(self) -> None:
        self.store.insert_request("c2", op="order.create", args={}, idempotency_key="k2")
        self.store.set_old_accept("c2", "old-abc")
        rec = self.store.get("c2")
        self.assertEqual(rec["state"], ST_OLD_ACCEPTED)
        self.assertEqual(rec["old_id"], "old-abc")
        self.assertEqual(rec["attempts"], 1)

        # decision_reasons is a JSON-text column and must accept a Python list.
        self.store.update("c2", decision_kind="drain_only",
                          decision_reasons=["原因一", "原因二"])
        rec = self.store.get("c2")
        self.assertEqual(rec["decision_kind"], "drain_only")
        self.assertEqual(rec["decision_reasons"], ["原因一", "原因二"])

    def test_set_answer_cas_is_exactly_once(self) -> None:
        self.store.insert_request("c3", op="query.get", args={}, idempotency_key=None)
        answer_ok = {"type": "RESP", "id": "c3", "outcome": "ok", "code": "OK_OLD"}
        self.assertTrue(self.store.set_answer("c3", answer_ok))
        # Second settlement loses the CAS even with a different answer.
        answer_doubt = {"type": "RESP", "id": "c3", "outcome": "in_doubt", "code": "X"}
        self.assertFalse(self.store.set_answer("c3", answer_doubt))
        rec = self.store.get("c3")
        self.assertEqual(rec["state"], ST_ANSWERED)
        self.assertEqual(rec["answer"]["code"], "OK_OLD")

    def test_in_doubt_answer_sets_in_doubt_state(self) -> None:
        self.store.insert_request("c4", op="payment.charge", args={}, idempotency_key="k4")
        ans = {"outcome": "in_doubt", "code": "OLD_SECOND_CONFIRM_TIMEOUT"}
        self.assertTrue(self.store.set_answer("c4", ans))
        self.assertEqual(self.store.get("c4")["state"], ST_IN_DOUBT)

    def test_event_log_append_order_and_detail(self) -> None:
        self.store.insert_request("c5", op="query.get", args={}, idempotency_key=None)
        s1 = self.store.add_event("c5", "RECEIVED", {"op": "query.get"})
        s2 = self.store.add_event("c5", "OLD_ACCEPT", {"old_id": "old-1"})
        self.assertLess(s1, s2)
        events = self.store.events("c5")
        self.assertEqual([e["kind"] for e in events], ["RECEIVED", "OLD_ACCEPT"])
        self.assertEqual(events[1]["detail"]["old_id"], "old-1")
        self.assertEqual([e["client_id"] for e in self.store.all_events()], ["c5", "c5"])

    def test_state_lists_counts_and_recovery_selection(self) -> None:
        # c6: answer-less, old accepted -> needs a driver after restart.
        self.store.insert_request("c6", op="query.get", args={}, idempotency_key=None)
        self.store.set_old_accept("c6", "old-6")
        # c7: explicitly in_doubt, reconcile pending -> background reconcile.
        self.store.insert_request("c7", op="payment.charge", args={}, idempotency_key="k7")
        self.store.set_old_accept("c7", "old-7")
        self.store.set_answer("c7", {"outcome": "in_doubt", "code": "X"})
        self.store.set_reconcile("c7", RC_PENDING)
        # c8: answered normally -> not in recovery set.
        self.store.insert_request("c8", op="query.get", args={}, idempotency_key=None)
        self.store.set_answer("c8", {"outcome": "ok", "code": "OK"})
        # c9: in_doubt but reconcile done -> no recovery work.
        self.store.insert_request("c9", op="query.get", args={}, idempotency_key=None)
        self.store.set_answer("c9", {"outcome": "in_doubt", "code": "Y"})
        self.store.set_reconcile("c9", RC_DONE, result={"state": "done"})

        recovery = {r["client_id"] for r in self.store.list_for_recovery()}
        self.assertEqual(recovery, {"c6", "c7"})
        self.assertEqual(self.store.count_state(ST_OLD_ACCEPTED), 1)  # only c6 (c7 moved)
        counts = self.store.counts_by_state()
        self.assertEqual(counts[ST_ANSWERED], 1)
        self.assertEqual(counts[ST_IN_DOUBT], 2)

        accepted = [r["client_id"] for r in self.store.list_by_state(ST_OLD_ACCEPTED)]
        self.assertEqual(accepted, ["c6"])

    def test_persistence_survives_reopen(self) -> None:
        self.store.insert_request("c10", op="order.create",
                                  args={"amount": 100}, idempotency_key="k10")
        self.store.set_old_accept("c10", "old-10")
        self.store.add_event("c10", "OLD_ACCEPT", {"old_id": "old-10"})
        self.store.close()

        reopened = Store(str(self.db))
        try:
            rec = reopened.get("c10")
            self.assertIsNotNone(rec)
            self.assertEqual(rec["old_id"], "old-10")
            self.assertEqual(rec["args"], {"amount": 100})
            kinds = [e["kind"] for e in reopened.events("c10")]
            self.assertEqual(kinds, ["OLD_ACCEPT"])
            self.assertEqual(reopened.get_meta("missing", "def"), "def")
            reopened.set_meta("cutover_at", "123.45")
            self.assertEqual(reopened.get_meta("cutover_at"), "123.45")
        finally:
            reopened.close()
        # Prevent tearDown from closing the already-closed store again issue:
        # close() is idempotent-ish (swallows sqlite errors).


if __name__ == "__main__":
    unittest.main()
