"""Connection ledger peak-gauge and connection-seconds math with a fake clock."""
from __future__ import annotations

import unittest

from bridge.ledger import ConnectionLedger


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def advance(self, dt: float) -> None:
        self.now += dt


class LedgerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.ledger = ConnectionLedger(clock=self.clock)

    def test_peak_and_seconds_over_overlapping_intervals(self) -> None:
        self.clock.advance(0.0)
        c1 = self.ledger.open("old", "old-submit", peer="a")
        c2 = self.ledger.open("old", "old-submit", peer="b")
        self.clock.advance(1.0)
        self.ledger.close(c2)  # c2 lives [0,1]
        self.clock.advance(1.0)
        self.ledger.close(c1)  # c1 lives [0,2]

        stats = self.ledger.summarize(0.0, 2.0)
        self.assertEqual(stats["peak_concurrent_total"], 2)
        # c1: 2s + c2: 1s = 3 connection-seconds.
        self.assertAlmostEqual(stats["conn_seconds_total"], 3.0, places=6)
        tag = stats["tags"]["old-submit"]
        self.assertEqual(tag["opened"], 2)
        self.assertEqual(tag["peak_concurrent"], 2)
        self.assertAlmostEqual(tag["conn_seconds"], 3.0, places=6)
        leg = stats["legs"]["old"]
        self.assertEqual(leg["peak_concurrent"], 2)

    def test_equal_timestamp_swap_does_not_double_count_peak(self) -> None:
        # Simulate the handoff swap: old connection closes at t=1 exactly when
        # the new connection opens at t=1.  Close events sort before opens.
        c_old = self.ledger.open("old", "old-submit")
        self.clock.advance(1.0)
        self.ledger.close(c_old)
        c_new = self.ledger.open("new", "new-handoff")  # opened at t=1
        self.clock.advance(1.0)
        self.ledger.close(c_new)  # closed at t=2

        stats = self.ledger.summarize(0.0, 2.0)
        self.assertEqual(stats["peak_concurrent_total"], 1)
        self.assertAlmostEqual(stats["conn_seconds_total"], 2.0, places=6)
        self.assertEqual(stats["legs"]["old"]["peak_concurrent"], 1)
        self.assertEqual(stats["legs"]["new"]["peak_concurrent"], 1)
        # At the exact boundary the gauge sees neither (close < t < open rule
        # uses opened_at <= t < closed_at; at t=1 old is closed, new is open).
        self.assertEqual(self.ledger.active_at(1.0), 1)
        self.assertEqual(self.ledger.active_at(0.5, tag="old-submit"), 1)
        self.assertEqual(self.ledger.active_at(1.5, tag="new-handoff"), 1)

    def test_window_clipping_counts_only_intersection(self) -> None:
        c = self.ledger.open("front", "client")  # t=0
        self.clock.advance(10.0)
        self.ledger.close(c)  # lives [0,10]
        # Window [2, 5] -> 3 seconds counted.
        tag = self.ledger.tag_stats("client", 2.0, 5.0)
        self.assertAlmostEqual(tag["conn_seconds"], 3.0, places=6)
        self.assertEqual(tag["peak_concurrent"], 1)

    def test_close_is_idempotent_and_active_filters(self) -> None:
        c1 = self.ledger.open("front", "client")
        c2 = self.ledger.open("old", "old-reconcile")
        self.assertEqual(self.ledger.active(), 2)
        self.assertEqual(self.ledger.active(leg="front"), 1)
        self.assertEqual(self.ledger.active(tag="old-reconcile"), 1)
        self.ledger.close(c1)
        self.ledger.close(c1)  # no double close / no negative counts
        self.assertEqual(self.ledger.closed_total, 1)
        self.assertEqual(self.ledger.active(), 1)
        self.ledger.close(c2)
        self.assertEqual(self.ledger.active(), 0)
        self.ledger.close(None)  # must be a no-op

    def test_sample_gauge_bins(self) -> None:
        c = self.ledger.open("old", "old-submit")
        self.clock.advance(1.0)
        self.ledger.close(c)
        samples = self.ledger.sample_gauge(0.0, 1.0, bins=4, tag="old-submit")
        self.assertEqual(len(samples), 4)
        self.assertTrue(all(v == 1 for v in samples))
        self.assertEqual(self.ledger.sample_gauge(0.0, 0.0), [])

    def test_empty_ledger_summary(self) -> None:
        stats = self.ledger.summarize()
        self.assertEqual(stats["peak_concurrent_total"], 0)
        self.assertEqual(stats["conn_seconds_total"], 0.0)
        self.assertEqual(stats["tags"], {})


if __name__ == "__main__":
    unittest.main()
