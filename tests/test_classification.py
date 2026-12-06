"""Conversion-safety classification matrix and partition tests."""
from __future__ import annotations

import unittest

from bridge.classification import (
    ConvertKind,
    CutoverConfig,
    classify,
    partition_resumable,
)


class ClassificationMatrixTests(unittest.TestCase):
    def test_read_only_ops_always_reissue(self) -> None:
        for op in ("query.get", "report.render", "search.query"):
            d = classify(op=op, idempotency_key=None, old_id="old-1", args={"x": 1})
            self.assertEqual(d.kind, ConvertKind.REISSUE, op)
            self.assertTrue(d.safe)
            self.assertIsNone(d.resume_token)

    def test_keyed_idempotent_mutation_reissues_under_shared_namespace(self) -> None:
        d = classify(op="order.create", idempotency_key="idem-1", old_id="old-1")
        self.assertEqual(d.kind, ConvertKind.REISSUE)
        self.assertTrue(d.safe)
        self.assertIn("idem-1", " ".join(d.reasons))

    def test_idempotent_without_key_is_drain(self) -> None:
        d = classify(op="order.create", idempotency_key=None, old_id="old-1")
        self.assertEqual(d.kind, ConvertKind.DRAIN)
        self.assertFalse(d.safe)

    def test_idempotent_with_key_but_unshared_namespace_is_drain(self) -> None:
        cfg = CutoverConfig(shared_idempotency_namespace=False)
        d = classify(op="order.create", idempotency_key="idem-1", old_id="old-1", config=cfg)
        self.assertEqual(d.kind, ConvertKind.DRAIN)
        self.assertFalse(d.safe)
        self.assertTrue(any("命名空间不共享" in r for r in d.reasons))

    def test_resume_supported_builds_token_with_fingerprint(self) -> None:
        args = {"seq": 3, "amount": 103, "currency": "CNY"}
        d = classify(op="fulfillment.start", idempotency_key="idem-2",
                     old_id="old-resume-1", args=args)
        self.assertEqual(d.kind, ConvertKind.RESUME)
        self.assertTrue(d.safe)
        token = d.resume_token
        self.assertIsNotNone(token)
        self.assertEqual(token["generation"], "old->new")
        self.assertEqual(token["old_id"], "old-resume-1")
        self.assertEqual(token["op"], "fulfillment.start")
        self.assertEqual(token["idempotency_key"], "idem-2")
        self.assertEqual(len(token["payload_fingerprint"]), 16)
        # Fingerprint is stable for equal payloads regardless of key order.
        d2 = classify(op="fulfillment.start", idempotency_key="idem-2",
                      old_id="old-resume-1",
                      args={"currency": "CNY", "amount": 103, "seq": 3})
        self.assertEqual(d2.resume_token["payload_fingerprint"],
                         token["payload_fingerprint"])
        # Different payload -> different fingerprint.
        d3 = classify(op="fulfillment.start", idempotency_key="idem-2",
                      old_id="old-resume-1", args={"seq": 999})
        self.assertNotEqual(d3.resume_token["payload_fingerprint"],
                            token["payload_fingerprint"])

    def test_resume_disabled_falls_back_to_keyed_reissue(self) -> None:
        cfg = CutoverConfig(allow_resume=False)
        d = classify(op="fulfillment.start", idempotency_key="idem-3",
                     old_id="old-3", config=cfg)
        self.assertEqual(d.kind, ConvertKind.REISSUE)
        self.assertTrue(d.safe)

    def test_resume_without_old_id_falls_back_to_reissue(self) -> None:
        d = classify(op="payout.schedule", idempotency_key="idem-4", old_id=None)
        self.assertEqual(d.kind, ConvertKind.REISSUE)

    def test_non_idempotent_never_converts(self) -> None:
        for op in ("payment.charge", "stock.reserve", "account.transfer"):
            d = classify(op=op, idempotency_key="very-stable-key",
                         old_id="old-9", args={"amount": 1})
            self.assertEqual(d.kind, ConvertKind.DRAIN, op)
            self.assertFalse(d.safe)
            self.assertTrue(any("非幂等" in r for r in d.reasons))

    def test_unknown_op_is_conservatively_drain(self) -> None:
        d = classify(op="totally.new.op", idempotency_key="k", old_id="old-x")
        self.assertEqual(d.kind, ConvertKind.DRAIN)
        self.assertFalse(d.safe)
        self.assertTrue(any("未在迁移能力矩阵" in r for r in d.reasons))

    def test_drain_strategy_forces_everything_to_drain(self) -> None:
        cfg = CutoverConfig(strategy="drain")
        d = classify(op="query.get", idempotency_key=None, old_id="old-1", config=cfg)
        self.assertEqual(d.kind, ConvertKind.DRAIN)
        self.assertFalse(d.safe)
        self.assertTrue(any("策略=drain" in r for r in d.reasons))

    def test_partition_buckets_and_attaches_decisions(self) -> None:
        records = [
            {"client_id": "rq", "op": "query.get", "idempotency_key": None, "old_id": "o1", "args": {}},
            {"client_id": "ro", "op": "order.create", "idempotency_key": "k2", "old_id": "o2", "args": {}},
            {"client_id": "rf", "op": "fulfillment.start", "idempotency_key": "k3", "old_id": "o3", "args": {}},
            {"client_id": "rp", "op": "payment.charge", "idempotency_key": "k4", "old_id": "o4", "args": {}},
            {"client_id": "ru", "op": "mystery.op", "idempotency_key": None, "old_id": None, "args": {}},
        ]
        buckets = partition_resumable(records, CutoverConfig())
        self.assertEqual([r["client_id"] for r in buckets["handoff_reissue"]], ["rq", "ro"])
        self.assertEqual([r["client_id"] for r in buckets["handoff_resume"]], ["rf"])
        self.assertEqual([r["client_id"] for r in buckets["drain_only"]], ["rp", "ru"])
        for rec in records:
            self.assertIsNotNone(rec["_decision"])
            self.assertIsInstance(rec["_decision"].kind, ConvertKind)

    def test_partition_under_drain_strategy(self) -> None:
        records = [
            {"client_id": "rq", "op": "query.get", "idempotency_key": None, "old_id": "o1", "args": {}},
            {"client_id": "rp", "op": "payment.charge", "idempotency_key": "k4", "old_id": "o4", "args": {}},
        ]
        buckets = partition_resumable(records, CutoverConfig(strategy="drain"))
        self.assertEqual(len(buckets["drain_only"]), 2)
        self.assertEqual(buckets["handoff_reissue"], [])
        self.assertEqual(buckets["handoff_resume"], [])


if __name__ == "__main__":
    unittest.main()
