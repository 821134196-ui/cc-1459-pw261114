"""Run cutover strategies against scripted stub backends and measure connections.

Every run spins up real TCP stub servers and a real proxy on ephemeral ports,
creates K concurrent client requests, waits until all K old ACCEPTs are
persisted (the exact "upgrade time with accepted-but-unfinished requests"
state), triggers cutover, waits for all client answers and background
reconciliation, then returns ledger-derived measurements plus the answer and
receipt-order evidence.

Two strategies are measured for every scenario:

* ``drain``   — cutover with policy ``drain``: all K correlations keep their
                old request connections and wait for the second confirmation;
* ``handoff`` — cutover with policy ``auto``: the classifier transfers the
                safe subset to the new backend and drains the rest on old.
"""
from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any

from .client import send_request
from .ledger import ConnectionLedger
from .new_backend import NewStub
from .old_backend import OldStub
from .proxy import Proxy, ProxyConfig
from .scenarios import Scenario, standard_scenarios
from .store import Store


async def run_scenario(
    scenario: Scenario,
    strategy: str,
    workdir: str | Path = ".runtime/bench",
    *,
    reconcile_interval: float = 0.02,
    reconcile_max_delay: float = 0.2,
    reconcile_deadline_s: float = 3.0,
    reconcile_max_attempts: int = 100,
) -> dict[str, Any]:
    assert strategy in ("drain", "handoff")
    workdir = Path(workdir)
    workdir.mkdir(parents=True, exist_ok=True)

    # The scenario's own conversion-set composition (independent of the
    # strategy policy actually invoked at cutover).  A drain run still contains
    # the same 9 convertible + 3 drain-only requests; the strategy only decides
    # what the proxy *does* at T0.
    composition = {"handoff_reissue": 0, "handoff_resume": 0, "drain_only": 0}
    for seed in scenario.seeds:
        composition[seed.expect_kind] = composition.get(seed.expect_kind, 0) + 1

    ledger = ConnectionLedger()
    old = OldStub(scenario.old_script())
    new = NewStub(scenario.new_script())
    old_port = await old.start()
    new_port = await new.start()

    db_path = workdir / f"{scenario.name}.{strategy}.db"
    # Each measurement run is a fresh experiment even when the same scenario
    # name/cids are reused: drop the previous run's database (and WAL sidecars)
    # so persisted answers from an earlier invocation cannot short-circuit the
    # requests via the client-id replay path.
    for suffix in ("", "-wal", "-shm"):
        sidecar = Path(str(db_path) + suffix)
        try:
            sidecar.unlink()
        except FileNotFoundError:
            pass
    store = Store(str(db_path))
    cfg = ProxyConfig(
        old_port=old_port,
        new_port=new_port,
        db_path=str(db_path),
        old_result_timeout=scenario.old_result_timeout,
        strategy="drain" if strategy == "drain" else "auto",
        shared_idempotency_namespace=scenario.shared_namespace,
        reconcile_interval=reconcile_interval,
        reconcile_max_delay=reconcile_max_delay,
        reconcile_deadline_s=reconcile_deadline_s,
        reconcile_max_attempts=reconcile_max_attempts,
        front_wait_timeout=30.0,
        recover_on_start=False,
    )
    proxy = Proxy(cfg, store=store, ledger=ledger)
    front_port = await proxy.start()

    loop = asyncio.get_running_loop()
    client_results: list[dict[str, Any]] = []

    async def client_one(seed) -> None:
        t_send = time.monotonic()
        try:
            resp = await send_request(
                "127.0.0.1", front_port, seed.cid, seed.op, seed.args,
                idempotency_key=seed.key, timeout=30.0,
            )
            t_done = time.monotonic()
            client_results.append({
                "index": seed.index,
                "cid": seed.cid,
                "op": seed.op,
                "expect_kind": seed.expect_kind,
                "ok": True,
                "latency_s": round(t_done - t_send, 6),
                "done_monotonic": t_done,
                "outcome": resp.get("outcome"),
                "code": resp.get("code"),
                "via": resp.get("via"),
                "old_id": resp.get("old_req_id"),
                "new_id": resp.get("new_req_id"),
            })
        except Exception as exc:  # noqa: BLE001
            client_results.append({
                "index": seed.index, "cid": seed.cid, "op": seed.op,
                "expect_kind": seed.expect_kind, "ok": False,
                "latency_s": round(time.monotonic() - t_send, 6),
                "done_monotonic": time.monotonic(),
                "error": f"{type(exc).__name__}: {exc}",
            })

    client_tasks = [asyncio.create_task(client_one(s)) for s in scenario.seeds]

    try:
        await proxy.wait_accepted(len(scenario.seeds), timeout=10.0)
        t_cut = time.monotonic()
        plan = await proxy.cutover(strategy=("drain" if strategy == "drain" else "auto"))
        await asyncio.gather(*client_tasks)
        t_clients = time.monotonic()
        await proxy.drain_background(timeout=15.0)
        t_end = time.monotonic()

        state_counts = store.counts_by_state()
        reconcile_counts = {"done": 0, "lost": 0, "pending": 0, "none": 0}
        event_kinds_by_cid: dict[str, list[str]] = {}
        for seed in scenario.seeds:
            rec = store.get(seed.cid)
            if rec is not None:
                rs = rec.get("reconcile_state") or "none"
                reconcile_counts[rs] = reconcile_counts.get(rs, 0) + 1
                event_kinds_by_cid[seed.cid] = [e["kind"] for e in store.events(seed.cid)]
    finally:
        await proxy.aclose()
        await old.aclose()
        await new.aclose()

    client_results.sort(key=lambda r: r["index"])
    for r in client_results:
        if "done_monotonic" in r:
            r["done_offset_after_cut_s"] = round(r["done_monotonic"] - t_cut, 6)
            del r["done_monotonic"]

    completion_order = [
        r["index"] for r in sorted(
            client_results, key=lambda r: r.get("done_offset_after_cut_s", 1e9)
        )
    ]
    old_receipt_order = [
        {"old_id": e.get("old_id"), "cid": e.get("cid"), "key": e.get("key"),
         "offset_after_cut_s": round(e["t"] - t_cut, 6)}
        for e in old.log if e.get("event") == "result_sent"
    ]
    old_receipt_order.sort(key=lambda e: e["offset_after_cut_s"])

    answer_counts: dict[str, int] = {}
    for r in client_results:
        key = f"{r.get('via')}:{r.get('code') or r.get('error')}"
        answer_counts[key] = answer_counts.get(key, 0) + 1

    return {
        "scenario": scenario.name,
        "description": scenario.description,
        "strategy": strategy,
        "k": len(scenario.seeds),
        "composition": composition,
        "plan": {k: v for k, v in plan.items() if k != "items"},
        "plan_items": plan.get("items", []),
        "timing": {
            "cut_to_clients_s": round(t_clients - t_cut, 6),
            "cut_to_reconcile_end_s": round(t_end - t_cut, 6),
        },
        "boundary": {
            "old_submit_at_cut": ledger.active_at(t_cut, tag="old-submit"),
            "front_at_cut": ledger.active_at(t_cut, leg="front"),
            "new_at_cut": ledger.active_at(t_cut, leg="new"),
        },
        "metrics_switch": ledger.summarize(t_cut, t_clients),
        "metrics_window": ledger.summarize(t_cut, t_end),
        "metrics_full": ledger.summarize(),
        "client_latency": {
            "mean_s": round(sum(r["latency_s"] for r in client_results) / len(client_results), 6),
            "max_s": round(max(r["latency_s"] for r in client_results), 6),
        },
        "answers": client_results,
        "answer_counts": answer_counts,
        "completion_order_by_index": completion_order,
        "old_receipt_order": old_receipt_order,
        "state_counts": state_counts,
        "reconcile_counts": reconcile_counts,
        "event_kinds": event_kinds_by_cid,
    }


async def run_all(
    workdir: str | Path = ".runtime/bench",
    *,
    scenarios: list[Scenario] | None = None,
    strategies: tuple[str, ...] = ("drain", "handoff"),
) -> dict[str, Any]:
    scenarios = scenarios or standard_scenarios()
    results: list[dict[str, Any]] = []
    for scenario in scenarios:
        for strategy in strategies:
            print(f"[benchmark] {scenario.name} / {strategy} ...", flush=True)
            result = await run_scenario(scenario, strategy, workdir)
            results.append(result)
            m = result["metrics_window"]
            print(
                f"  peak_total={m['peak_concurrent_total']} "
                f"old_cs={m['legs'].get('old', {}).get('conn_seconds')} "
                f"new_cs={m['legs'].get('new', {}).get('conn_seconds')} "
                f"front_cs={m['legs'].get('front', {}).get('conn_seconds')} "
                f"answers={result['answer_counts']}",
                flush=True,
            )
            # Let transport close callbacks / GC settle between experiments so
            # one run's teardown scheduling cannot perturb the next run's
            # sub-100ms timing windows.
            await asyncio.sleep(0.05)
    return {"results": results}
