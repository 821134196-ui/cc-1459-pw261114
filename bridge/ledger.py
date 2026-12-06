"""Connection occupancy ledger.

Every TCP connection the proxy owns — the front leg accepted from clients and
the upstream legs opened to the old/new backends — is registered here with a
``leg`` and a ``tag``.  The ledger records open/close timestamps on a monotonic
clock and derives, for any measurement window:

* ``peak_concurrent`` — the largest number of simultaneously open connections
  (the answer to "how many extra connections does this strategy hold?");
* ``conn_seconds`` — the integral of connection count over time (the answer to
  "how much connection capacity does the strategy consume while receipts are
  reordered/delayed?");
* per-tag breakdowns so old-legacy, new-handoff and reconcile connections are
  never mixed together.

The ledger is intentionally lock-free: all calls happen on the single asyncio
event-loop thread.
"""
from __future__ import annotations

import itertools
import time
from dataclasses import dataclass, field
from typing import Any, Callable


@dataclass
class ConnRecord:
    cid: int
    leg: str          # "front" | "old" | "new"
    tag: str          # e.g. client / old-submit / old-reconcile / new-direct / new-handoff
    peer: str
    opened_at: float
    closed_at: float | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


class ConnectionLedger:
    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._seq = itertools.count(1)
        self.conns: dict[int, ConnRecord] = {}
        self.opened_total = 0
        self.closed_total = 0

    def open(self, leg: str, tag: str, peer: str = "", **metadata: Any) -> int:
        cid = next(self._seq)
        self.conns[cid] = ConnRecord(
            cid=cid, leg=leg, tag=tag, peer=peer,
            opened_at=self._clock(), metadata=metadata,
        )
        self.opened_total += 1
        return cid

    def close(self, cid: int | None) -> None:
        if cid is None:
            return
        rec = self.conns.get(cid)
        if rec is not None and rec.closed_at is None:
            rec.closed_at = self._clock()
            self.closed_total += 1

    def active(self, leg: str | None = None, tag: str | None = None) -> int:
        return sum(
            1
            for r in self.conns.values()
            if r.closed_at is None
            and (leg is None or r.leg == leg)
            and (tag is None or r.tag == tag)
        )

    def active_at(self, t: float, *, leg: str | None = None, tag: str | None = None) -> int:
        """Exact gauge value at an arbitrary monotonic timestamp."""
        return sum(
            1
            for r in self.conns.values()
            if (leg is None or r.leg == leg)
            and (tag is None or r.tag == tag)
            and r.opened_at <= t
            and t < (r.closed_at if r.closed_at is not None else float("inf"))
        )

    # ------------------------------------------------------------------ stats

    def _intervals(self, tag: str | None, leg: str | None, ws: float, we: float):
        for r in self.conns.values():
            if tag is not None and r.tag != tag:
                continue
            if leg is not None and r.leg != leg:
                continue
            close = r.closed_at if r.closed_at is not None else we
            lo = max(r.opened_at, ws)
            hi = min(close, we)
            if hi > lo:
                yield lo, hi, r

    @staticmethod
    def _peak_and_seconds(intervals) -> tuple[int, float]:
        events: list[tuple[float, int]] = []
        seconds = 0.0
        for lo, hi, _r in intervals:
            seconds += hi - lo
            events.append((lo, +1))
            events.append((hi, -1))
        # At an identical timestamp process closes (-1) before opens (+1) so
        # zero-length hand-offs are not counted as overlapping.
        events.sort(key=lambda e: (e[0], e[1]))
        current = peak = 0
        for _ts, delta in events:
            current += delta
            if current > peak:
                peak = current
        return peak, seconds

    def tag_stats(self, tag: str, ws: float, we: float) -> dict[str, Any]:
        intervals = list(self._intervals(tag, None, ws, we))
        peak, seconds = self._peak_and_seconds(intervals)
        return {
            "tag": tag,
            "opened": sum(1 for r in self.conns.values() if r.tag == tag),
            "peak_concurrent": peak,
            "conn_seconds": round(seconds, 6),
        }

    def leg_stats(self, leg: str, ws: float, we: float) -> dict[str, Any]:
        intervals = list(self._intervals(None, leg, ws, we))
        peak, seconds = self._peak_and_seconds(intervals)
        tags = sorted({r.tag for r in self.conns.values() if r.leg == leg})
        return {
            "leg": leg,
            "opened": sum(1 for r in self.conns.values() if r.leg == leg),
            "peak_concurrent": peak,
            "conn_seconds": round(seconds, 6),
            "tags": {t: self.tag_stats(t, ws, we) for t in tags},
        }

    def summarize(self, window_start: float | None = None, window_end: float | None = None) -> dict[str, Any]:
        """Full accounting over ``[window_start, window_end]``.

        Defaults to the span from the first open to the last close (or now).
        """
        if not self.conns:
            return {"window_start": 0.0, "window_end": 0.0, "tags": {}, "legs": {},
                    "peak_concurrent_total": 0, "conn_seconds_total": 0.0,
                    "opened_total": 0, "closed_total": 0}
        first_open = min(r.opened_at for r in self.conns.values())
        last_close = max(
            (r.closed_at if r.closed_at is not None else self._clock())
            for r in self.conns.values()
        )
        ws = first_open if window_start is None else window_start
        we = last_close if window_end is None else window_end

        all_intervals = list(self._intervals(None, None, ws, we))
        peak_total, seconds_total = self._peak_and_seconds(all_intervals)

        tags = sorted({r.tag for r in self.conns.values()})
        legs = sorted({r.leg for r in self.conns.values()})
        return {
            "window_start": round(ws, 6),
            "window_end": round(we, 6),
            "window_seconds": round(max(0.0, we - ws), 6),
            "opened_total": self.opened_total,
            "closed_total": self.closed_total,
            "peak_concurrent_total": peak_total,
            "conn_seconds_total": round(seconds_total, 6),
            "tags": {t: self.tag_stats(t, ws, we) for t in tags},
            "legs": {l: self.leg_stats(l, ws, we) for l in legs},
        }

    def sample_gauge(
        self,
        window_start: float,
        window_end: float,
        bins: int = 24,
        *,
        leg: str | None = None,
        tag: str | None = None,
    ) -> list[int]:
        """Sample the concurrent-connection gauge at bin midpoints (for charts)."""
        if window_end <= window_start or bins <= 0:
            return []
        step = (window_end - window_start) / bins
        out: list[int] = []
        for i in range(bins):
            t = window_start + (i + 0.5) * step
            count = 0
            for r in self.conns.values():
                if leg is not None and r.leg != leg:
                    continue
                if tag is not None and r.tag != tag:
                    continue
                close = r.closed_at if r.closed_at is not None else float("inf")
                if r.opened_at <= t < close:
                    count += 1
            out.append(count)
        return out
