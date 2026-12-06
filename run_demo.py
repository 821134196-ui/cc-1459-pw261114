#!/usr/bin/env python3
"""Narrated end-to-end demo: fault separation + cutover strategies.

Runs two live scenarios against scripted stub backends:

1. ``faults``  — timeout / disconnect-with-late-terminal / lost backend,
                  showing how the proxy separates the three outcome classes
                  and what explicit result an unsafe request gets.
2. ``ordering`` — the reverse-slow-safe 12-request mix under both strategies,
                  printing the measured connection accounting.

Usage:
    python3 run_demo.py
"""
from __future__ import annotations

import asyncio
import logging
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from bridge.benchmark import run_scenario  # noqa: E402
from bridge.client import send_request, send_status  # noqa: E402
from bridge.ledger import ConnectionLedger  # noqa: E402
from bridge.new_backend import NewStub  # noqa: E402
from bridge.old_backend import OldStub  # noqa: E402
from bridge.proxy import Proxy, ProxyConfig  # noqa: E402
from bridge.scenarios import build_scenario, fault_demo_seeds  # noqa: E402
from bridge.store import Store  # noqa: E402


def banner(title: str) -> None:
    print("\n" + "=" * 78)
    print(title)
    print("=" * 78)


async def demo_faults(tmp: Path) -> None:
    banner("PART 1 — 超时 / 断线 / 后端终态 分开处理（auto 策略）")
    seeds = fault_demo_seeds()
    ledger = ConnectionLedger()
    old = OldStub({s.key: s.old for s in seeds})
    new = NewStub({s.key: s.new for s in seeds})
    old_port = await old.start()
    new_port = await new.start()
    db = tmp / "faults.db"
    store = Store(str(db))
    cfg = ProxyConfig(
        old_port=old_port, new_port=new_port, db_path=str(db),
        old_result_timeout=0.12, reconcile_interval=0.02,
        reconcile_max_attempts=100, strategy="auto", recover_on_start=False,
    )
    proxy = Proxy(cfg, store=store, ledger=ledger)
    port = await proxy.start()
    try:
        tasks = [
            asyncio.create_task(send_request(
                "127.0.0.1", port, s.cid, s.op, s.args,
                idempotency_key=s.key, timeout=10))
            for s in seeds
        ]
        responses = await asyncio.gather(*tasks, return_exceptions=True)
        await proxy.drain_background(timeout=5)

        for seed, resp in zip(seeds, responses):
            print(f"\n● {seed.cid}  op={seed.op}  expect={seed.expect_kind}")
            if isinstance(resp, Exception):
                print(f"  client error: {resp!r}")
                continue
            print(f"  -> outcome={resp['outcome']} code={resp['code']} via={resp.get('via')}")
            print(f"     message={resp['message']}")
            print(f"     old_id={resp.get('old_req_id')} new_id={resp.get('new_req_id')}")
            status = await send_status("127.0.0.1", port, seed.cid, timeout=5)
            print(f"  STATUS_REQ -> status={status.get('status')} "
                  f"reconcile={status.get('reconcile_state') or (status.get('answer') or {}).get('code')}")
            kinds = [e["kind"] for e in store.events(seed.cid)]
            print(f"  event chain: {' -> '.join(kinds)}")

        print("\n连接账本（故障演示全程）:")
        stats = ledger.summarize()
        for tag, t in stats["tags"].items():
            print(f"  {tag:16s} opened={t['opened']:2d} peak={t['peak_concurrent']} "
                  f"conn_seconds={t['conn_seconds']:.3f}")
    finally:
        await proxy.aclose()
        await old.aclose()
        await new.aclose()


async def demo_ordering(tmp: Path) -> None:
    banner("PART 2 — 回执顺序控制：reverse-slow-safe，K=12，两种策略对比")
    scenario = build_scenario(
        "demo-reverse", k=12, ordering="reverse", rank_step=0.07,
        description="回执逆序，最慢的是可转换的只读请求",
    )
    for strategy in ("drain", "handoff"):
        result = await run_scenario(scenario, strategy, tmp / "bench")
        sw = result["metrics_switch"]

        def leg_peak(name: str) -> int:
            return int((sw["legs"].get(name) or {}).get("peak_concurrent") or 0)

        def leg_cs(name: str) -> float:
            return float((sw["legs"].get(name) or {}).get("conn_seconds") or 0.0)

        print(f"\n[{strategy}] plan={result['plan']}")
        print(f"  场景转换集合构成(与策略无关): {result['composition']}")
        print(f"  完成顺序(请求序号): {result['completion_order_by_index']}")
        print(f"  旧回执顺序(序号): {[e['cid'].split('-')[1] for e in result['old_receipt_order']]}")
        print(f"  峰值后端连接(切换窗)={sw['peak_concurrent_total']}  "
              f"old-submit峰值={sw['tags'].get('old-submit', {}).get('peak_concurrent', 0)}  "
              f"new峰值={leg_peak('new')}")
        print(f"  连接秒: old={leg_cs('old'):.3f} "
              f"new={leg_cs('new'):.3f} front={leg_cs('front'):.3f}")
        print(f"  客户端等待 mean={result['client_latency']['mean_s']:.3f}s "
              f"max={result['client_latency']['max_s']:.3f}s")
        print(f"  应答分布: {result['answer_counts']}")
        print(f"  对账: {result['reconcile_counts']}")


async def main() -> int:
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")
    # State DBs go to a local temp dir: /workspace is a 9p host mount whose
    # SQLite commit tail latency would add noise to the scripted timing paths.
    tmp = Path(tempfile.mkdtemp(prefix="genbridge-demo-"))
    tmp.mkdir(parents=True, exist_ok=True)
    await demo_faults(tmp)
    await demo_ordering(tmp)
    banner("DONE — 运行 `python3 run_benchmark.py` 生成完整报告 reports/connection-measurement.md")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
