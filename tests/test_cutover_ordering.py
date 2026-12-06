"""Cutover experiments: receipt order, T0 gauge, mixed routing, occupancy comparison.

These run the same real-TCP benchmark harness used to produce
``reports/connection-measurement.json`` but with a small K=8 scripted mix and
assert the behavioral invariants the report's conclusions rest on.
"""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from bridge.benchmark import run_scenario
from bridge.protocol import C_OK_OLD
from bridge.scenarios import build_scenario
from bridge.store import (
    EV_HANDOFF_DECISION,
    EV_HANDOFF_DETACH,
    EV_NEW_FINAL,
    Store,
)
from tests._stack import AsyncTestCase


def _receipt_indices(result: dict) -> list[int]:
    return [int(e["cid"].split("-")[1]) for e in result["old_receipt_order"]]


class CutoverOrderingTests(AsyncTestCase):
    async def test_drain_follows_scripted_receipt_order_and_holds_k_at_t0(self) -> None:
        tmp = Path(tempfile.mkdtemp(prefix="genbridge-cut-drain-"))
        scenario = build_scenario(
            "ut-drain", k=8, ordering="fifo",
            # Generous spacing so the T0 barrier/cutover window cannot race the
            # fastest scripted terminal even on a loaded CI-style host.
            base_delay=0.05, rank_step=0.08,
        )
        result = await run_scenario(
            scenario, "drain", tmp,
            reconcile_interval=0.01, reconcile_max_delay=0.05, reconcile_deadline_s=2.0,
        )
        self.assertTrue(all(a.get("ok") for a in result["answers"]), result["answers"])
        # Every request is answered from the old second confirmation.
        self.assertEqual(result["answer_counts"], {f"old:{C_OK_OLD}": 8})
        # Completion order is exactly the scripted old-receipt order.
        self.assertEqual(result["completion_order_by_index"], _receipt_indices(result))
        self.assertEqual(result["completion_order_by_index"], list(range(8)))
        # At T0 all K request-scoped old connections and all K front connections
        # are live (the peak-gauge claim).
        self.assertEqual(result["boundary"]["old_submit_at_cut"], 8)
        self.assertEqual(result["boundary"]["front_at_cut"], 8)
        self.assertEqual(
            result["metrics_switch"]["tags"]["old-submit"]["peak_concurrent"], 8
        )
        self.assertEqual(
            result["composition"],
            {"handoff_reissue": 4, "handoff_resume": 2, "drain_only": 2},
        )

    async def test_handoff_routes_safe_set_to_new_and_drains_unsafe_on_old(self) -> None:
        tmp = Path(tempfile.mkdtemp(prefix="genbridge-cut-hand-"))
        scenario = build_scenario(
            "ut-mix", k=8, ordering="fifo",
            base_delay=0.05, rank_step=0.08,
            new_delay=0.03,
        )
        drain = await run_scenario(
            scenario, "drain", tmp,
            reconcile_interval=0.01, reconcile_max_delay=0.05, reconcile_deadline_s=2.0,
        )
        hand = await run_scenario(
            scenario, "handoff", tmp,
            reconcile_interval=0.01, reconcile_max_delay=0.05, reconcile_deadline_s=2.0,
        )

        # Routing distribution for the 8-request cycle:
        # i=0 query, i=1 order, i=4 order, i=5 query? -> pattern i%4:
        #   0 query(reissue), 1 order(reissue), 2 fulfillment(resume), 3 payment(drain)
        # over i=0..7 -> reissue i∈{0,1,4,5} = 4; resume i∈{2,6} = 2; drain i∈{3,7}=2.
        self.assertEqual(hand["answer_counts"], {
            "new-handoff:OK_NEW_HANDOFF": 4,
            "new-resume:OK_NEW_RESUME": 2,
            f"old:{C_OK_OLD}": 2,
        })
        self.assertEqual(hand["composition"],
                         {"handoff_reissue": 4, "handoff_resume": 2, "drain_only": 2})
        # T0 gauge is K under both strategies; the swap never stacks connections.
        self.assertEqual(hand["boundary"]["old_submit_at_cut"], 8)
        self.assertEqual(drain["boundary"]["old_submit_at_cut"], 8)
        # All 6 converted calls are issued to the new backend and accounted.
        sw = hand["metrics_switch"]["tags"]
        self.assertEqual(sw["new-handoff"]["opened"], 4)
        self.assertEqual(sw["new-resume"]["opened"], 2)
        self.assertGreaterEqual(hand["metrics_switch"]["legs"]["new"]["peak_concurrent"], 5)
        # Reconciliation closes out the 6 handed-off old jobs; the 2 drain
        # requests never spawn reconciliation.
        self.assertEqual(hand["reconcile_counts"],
                         {"done": 6, "lost": 0, "pending": 0, "none": 2})

        # Persisted correspondence + event chains in the real SQLite file.
        store = Store(str(tmp / "ut-mix.handoff.db"))
        try:
            for seed in scenario.seeds:
                rec = store.get(seed.cid)
                self.assertIsNotNone(rec)
                self.assertTrue(rec["old_id"], f"{seed.cid} missing old_id mapping")
                if seed.expect_kind == "drain_only":
                    self.assertEqual(rec["answer"]["code"], C_OK_OLD)
                    self.assertIsNone(rec["new_id"])
                else:
                    self.assertTrue(rec["new_id"].startswith("new-"))
                    self.assertEqual(rec["answer"]["outcome"], "ok")

            resume_seed = scenario.seeds[2]  # fulfillment.start -> resume
            kinds = [e["kind"] for e in store.events(resume_seed.cid)]
            self.assertIn(EV_HANDOFF_DECISION, kinds)
            self.assertIn(EV_HANDOFF_DETACH, kinds)
            self.assertIn(EV_NEW_FINAL, kinds)
            decision_event = next(
                e for e in store.events(resume_seed.cid) if e["kind"] == EV_HANDOFF_DECISION
            )
            self.assertEqual(decision_event["detail"]["kind"], "handoff_resume")
            late = [e for e in store.events(resume_seed.cid) if e["kind"] == "OLD_LATE_TERMINAL"]
            self.assertEqual(len(late), 1)
        finally:
            store.close()

        # Occupancy trade-off: with spaced slow old receipts, handoff cuts the
        # switch-window OLD connection-seconds substantially; the new leg adds
        # only a short, bounded duration.
        d_old_cs = drain["metrics_switch"]["legs"]["old"]["conn_seconds"]
        h_old_cs = hand["metrics_switch"]["legs"]["old"]["conn_seconds"]
        h_new_cs = hand["metrics_switch"]["legs"]["new"]["conn_seconds"]
        self.assertLess(h_old_cs, d_old_cs * 0.7)
        self.assertLess(h_new_cs, d_old_cs * 0.35)
        # Both runs answered every client with a definite terminal result.
        self.assertEqual(len(hand["answers"]), 8)
        self.assertTrue(all(a.get("outcome") in ("ok", "error", "in_doubt")
                            for a in hand["answers"]))


if __name__ == "__main__":
    unittest.main()
