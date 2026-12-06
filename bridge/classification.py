"""The cross-version resumable request set.

At cutover the proxy holds a set of correlations whose old backend has sent
the *first* confirmation (ACCEPT) but not yet the second (RESULT).  Each such
request is classified into exactly one continuation class:

``handoff_reissue``
    Safe to issue a fresh one-shot CALL to the new backend.  Used for
    read-only operations (re-execution has no side effect) and for idempotent
    mutations carrying a stable idempotency key whose dedup namespace is
    shared across the two generations during the migration.

``handoff_resume``
    The new backend explicitly supports resuming an old accepted request via
    a resume token built from ``old_id`` (+ accepted payload fingerprint).  The
    same logical request continues on the new generation instead of being
    re-executed blindly.

``drain_only``
    Cannot be safely converted (non-idempotent mutation without a cross-generation
    dedup/resume guarantee, unknown operation, missing key, or a non-shared
    namespace).  The proxy keeps waiting for the old second confirmation; if the
    old leg then times out or disconnects with unknown outcome, the client gets
    an explicit ``in_doubt`` result with a persistent reconciliation handle
    instead of a guessed success.

The classifier is pure and fully deterministic so the cutover plan (and the
benchmark's expected counts) is reproducible.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class ConvertKind(str, Enum):
    REISSUE = "handoff_reissue"
    RESUME = "handoff_resume"
    DRAIN = "drain_only"


@dataclass(frozen=True)
class OpSpec:
    op: str
    side_effect: str  # "none" | "idempotent" | "non_idempotent"
    new_resume_supported: bool = False
    description: str = ""


# Operation registry for the demo/stub world.  A real deployment would load
# this from the migration capability matrix; here it is explicit and tested.
OP_REGISTRY: dict[str, OpSpec] = {
    # ---- read-only: always safe to re-issue ----
    "query.get": OpSpec("query.get", "none", description="按主键只读查询"),
    "report.render": OpSpec("report.render", "none", description="渲染只读报表"),
    "search.query": OpSpec("search.query", "none", description="只读搜索"),
    # ---- idempotent keyed mutations: safe when the idempotency namespace is shared ----
    "order.create": OpSpec(
        "order.create", "idempotent", new_resume_supported=False,
        description="创建订单（客户端幂等键，两代共享去重）",
    ),
    "subscription.renew": OpSpec(
        "subscription.renew", "idempotent", new_resume_supported=False,
        description="续费订阅（幂等键）",
    ),
    # ---- idempotent mutations with explicit cross-version resume ----
    "fulfillment.start": OpSpec(
        "fulfillment.start", "idempotent", new_resume_supported=True,
        description="启动履约（新后端支持 old_id 续接令牌）",
    ),
    "payout.schedule": OpSpec(
        "payout.schedule", "idempotent", new_resume_supported=True,
        description="安排打款（支持跨代续接）",
    ),
    # ---- non-idempotent: never safe to blindly transfer ----
    "payment.charge": OpSpec(
        "payment.charge", "non_idempotent",
        description="扣款（无跨代幂等/续接保证，重复执行风险）",
    ),
    "stock.reserve": OpSpec(
        "stock.reserve", "non_idempotent",
        description="库存预占（非幂等）",
    ),
    "account.transfer": OpSpec(
        "account.transfer", "non_idempotent",
        description="账户转账（非幂等）",
    ),
}


@dataclass
class CutoverConfig:
    """Migration-policy inputs to the classifier."""

    # "drain"   -> the cutover does not transfer anything; wait for all old
    #              second confirmations (faults -> explicit in_doubt).
    # "auto"     -> transfer the safely convertible set at cutover; drain the
    #              rest on the old generation.
    strategy: str = "auto"
    shared_idempotency_namespace: bool = True
    allow_resume: bool = True


@dataclass
class Decision:
    kind: ConvertKind
    safe: bool
    reasons: list[str] = field(default_factory=list)
    resume_token: dict[str, Any] | None = None

    @property
    def label(self) -> str:
        return self.kind.value


def classify(
    *,
    op: str,
    idempotency_key: str | None,
    old_id: str | None = None,
    args: dict[str, Any] | None = None,
    config: CutoverConfig | None = None,
) -> Decision:
    """Decide the continuation class for one accepted-but-unfinished request."""
    cfg = config or CutoverConfig()
    spec = OP_REGISTRY.get(op)

    if cfg.strategy == "drain":
        return Decision(
            ConvertKind.DRAIN, False,
            ["策略=drain：切换期间不主动转接，等待旧协议第二次确认"],
        )

    if spec is None:
        return Decision(
            ConvertKind.DRAIN, False,
            [f"未在迁移能力矩阵中登记的操作 {op!r}：按最保守策略仅等待旧结果"],
        )

    reasons = [f"操作 {op}（{spec.description or spec.side_effect}）副作用类别={spec.side_effect}"]

    # 1) Pure reads are always safe to re-execute.
    if spec.side_effect == "none":
        return Decision(
            ConvertKind.REISSUE, True,
            reasons + ["只读操作：向新后端重发不产生重复副作用"],
        )

    # 2) New backend can resume from the old ACCEPT token.
    if spec.new_resume_supported and cfg.allow_resume and old_id:
        token = {
            "generation": "old->new",
            "old_id": old_id,
            "op": op,
            "idempotency_key": idempotency_key,
            "payload_fingerprint": _fingerprint(args or {}),
        }
        return Decision(
            ConvertKind.RESUME, True,
            reasons + [f"新后端支持基于旧 ACCEPT（{old_id}）的续接，使用 resume 令牌而非盲目重发"],
            resume_token=token,
        )

    # 3) Keyed idempotent mutation with a shared dedup namespace.
    if spec.side_effect == "idempotent":
        if idempotency_key and cfg.shared_idempotency_namespace:
            return Decision(
                ConvertKind.REISSUE, True,
                reasons + [
                    f"携带稳定幂等键 {idempotency_key!r}，且两代共享去重命名空间："
                    "新后端重复调用不会产生二次效果",
                ],
            )
        if idempotency_key and not cfg.shared_idempotency_namespace:
            return Decision(
                ConvertKind.DRAIN, False,
                reasons + ["虽有幂等键，但两代去重命名空间不共享：旧请求可能已在旧系统执行，"
                           "转接重发存在跨代重复风险"],
            )
        return Decision(
            ConvertKind.DRAIN, False,
            reasons + ["幂等操作但缺少稳定幂等键，无法证明重放安全"],
        )

    # 4) Non-idempotent mutations: never convert.
    return Decision(
        ConvertKind.DRAIN, False,
        reasons + ["非幂等变更且无跨代续接/去重保证：旧请求已被接受，"
                   "主动转接可能造成重复执行；保留在旧链路等待终态"],
    )


def _fingerprint(args: dict[str, Any]) -> str:
    import hashlib
    import json

    blob = json.dumps(args, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:16]


def partition_resumable(
    records: list[dict[str, Any]], config: CutoverConfig
) -> dict[str, list[dict[str, Any]]]:
    """Split persisted correlations into the cross-version set and the drain set.

    Each record is a Store row (dicts with parsed JSON fields).  Returns
    ``{"reissue": [...], "resume": [...], "drain_only": [...]}`` and attaches
    the fresh ``Decision`` under ``_decision`` for callers that need it.
    """
    buckets: dict[str, list[dict[str, Any]]] = {
        ConvertKind.REISSUE.value: [],
        ConvertKind.RESUME.value: [],
        ConvertKind.DRAIN.value: [],
    }
    for rec in records:
        decision = classify(
            op=rec["op"],
            idempotency_key=rec.get("idempotency_key"),
            old_id=rec.get("old_id"),
            args=rec.get("args") or {},
            config=config,
        )
        rec["_decision"] = decision
        buckets[decision.kind.value].append(rec)
    return buckets
