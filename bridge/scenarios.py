"""Deterministic scenario scripts for the measurement and the demo.

A scenario is a list of :class:`Seed` requests with an explicit operation from
the capability registry and an explicit :class:`OldStep` / :class:`NewStep`
script.  Because every request carries a unique ``idempotency_key``, the stub
backends can schedule each receipt independently and the benchmark can verify
the exact order in which old second confirmations are delivered.

The standard 12-request mix is one full cycle of the conversion matrix:

* 3 x ``query.get``           -> handoff_reissue  (read-only)
* 3 x ``order.create``        -> handoff_reissue  (shared idempotency key)
* 3 x ``fulfillment.start``   -> handoff_resume   (new-side resume token)
* 3 x ``payment.charge``      -> drain_only       (non-idempotent)

So the cutover set is 9 safely transferable + 3 drain-only.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .new_backend import NewStep
from .old_backend import OldStep

PATTERN = [
    ("query.get", "handoff_reissue"),
    ("order.create", "handoff_reissue"),
    ("fulfillment.start", "handoff_resume"),
    ("payment.charge", "drain_only"),
]


@dataclass
class Seed:
    index: int
    cid: str
    op: str
    key: str
    expect_kind: str
    args: dict[str, Any]
    old: OldStep
    new: NewStep


@dataclass
class Scenario:
    name: str
    description: str
    seeds: list[Seed]
    new_delay: float = 0.025
    old_result_timeout: float = 2.0
    shared_namespace: bool = True

    def old_script(self) -> dict[str, OldStep]:
        return {s.key: s.old for s in self.seeds}

    def new_script(self) -> dict[str, NewStep]:
        return {s.key: s.new for s in self.seeds}


def _delay_ranks(ordering: str, k: int) -> list[int]:
    """Return the delay rank (0 = fastest RESULT) for each submission index."""
    if ordering == "fifo":
        # Submission order == completion order; the slowest is index k-1,
        # which in the standard mix is a payment.charge (drain-only).
        return list(range(k))
    if ordering == "reverse":
        # Exact reverse: the slowest is index 0, a read-only query (safe).
        return list(range(k - 1, -1, -1))
    if ordering == "burst":
        # Everyone completes almost together, early.
        return [0] * k
    if ordering == "mixed":
        # A fixed out-of-order permutation with a long safe tail and a long
        # unsafe tail.
        perm = [2, 0, 5, 1, 8, 3, 11, 6, 9, 4, 10, 7]
        ranks = [0] * k
        for rank, idx in enumerate(perm):
            if idx < k:
                ranks[idx] = rank
        return ranks
    raise ValueError(f"unknown ordering {ordering!r}")


def build_scenario(
    name: str,
    *,
    k: int = 12,
    ordering: str = "fifo",
    base_delay: float = 0.04,
    rank_step: float = 0.06,
    new_delay: float = 0.025,
    old_result_timeout: float = 2.0,
    shared_namespace: bool = True,
    description: str = "",
) -> Scenario:
    ranks = _delay_ranks(ordering, k)
    seeds: list[Seed] = []
    for i in range(k):
        op, expect = PATTERN[i % len(PATTERN)]
        key = f"idem-{i:03d}"
        delay = base_delay + ranks[i] * rank_step if ordering != "burst" else base_delay + 0.01 * (i % 3)
        args = {
            "seq": i,
            "amount": 100 + i,
            "currency": "CNY",
            "payload": f"request-{i}",
        }
        old = OldStep(
            accept_delay=0.005 + (i % 4) * 0.002,
            complete_after=round(delay, 4),
            outcome="ok",
            code="OLD_OK",
            data={"old_seq": i, "detail": f"old result for request {i}"},
        )
        new = NewStep(
            delay=new_delay + (i % 3) * 0.005,
            outcome="ok",
            code="NEW_OK",
            data={"new_seq": i, "detail": f"new result for request {i}"},
        )
        seeds.append(Seed(
            index=i, cid=f"c-{i:03d}-{name}", op=op, key=key,
            expect_kind=expect, args=args, old=old, new=new,
        ))
    return Scenario(
        name=name, description=description or ordering, seeds=seeds,
        new_delay=new_delay, old_result_timeout=old_result_timeout,
        shared_namespace=shared_namespace,
    )


def standard_scenarios() -> list[Scenario]:
    """The three receipt-order experiments used by the benchmark report."""
    return [
        build_scenario(
            "fifo-slow-unsafe",
            k=12, ordering="fifo",
            description="回执按提交顺序到达；最慢的第 12 个是不可转换的 payment.charge",
        ),
        build_scenario(
            "reverse-slow-safe",
            k=12, ordering="reverse", rank_step=0.07,
            description="回执逆序到达；最慢的是第 1 个只读 query（可转接）",
        ),
        build_scenario(
            "burst-early",
            k=12, ordering="burst",
            description="旧回执在切流后很快集中到达（等待策略成本下限）",
        ),
    ]


def fault_demo_seeds() -> list[Seed]:
    """Small scripted mix exercising timeout / disconnect / late terminal."""
    return [
        # 0: read whose second confirmation is delayed past the watchdog.
        Seed(0, "c-fault-timeout", "query.get", "idem-fault-0", "handoff_reissue",
             {"seq": 0},
             OldStep(accept_delay=0.01, complete_after=0.35,
                     data={"old_seq": 0}),
             NewStep(delay=0.02, data={"new_seq": 0})),
        # 1: old connection drops after ACCEPT (FIN), job later completes via QUERY.
        Seed(1, "c-fault-disconnect-safe", "report.render", "idem-fault-1",
             "handoff_reissue", {"seq": 1},
             OldStep(accept_delay=0.01, complete_after=0.25, drop_after=0.04,
                     data={"old_seq": 1}),
             NewStep(delay=0.02, data={"new_seq": 1})),
        # 2: non-idempotent charge, connection drops and the backend job is lost.
        Seed(2, "c-fault-lost-unsafe", "payment.charge", "idem-fault-2",
             "drain_only", {"seq": 2, "amount": 999},
             OldStep(accept_delay=0.01, complete_after=None, drop_after=0.04,
                     drop_kills_job=True),
             NewStep(delay=0.02)),
    ]
