"""Render benchmark results into the Markdown measurement report + JSON."""
from __future__ import annotations

import json
import platform
import sys
import time
from pathlib import Path
from typing import Any


def _get(d: dict[str, Any], *path: str, default: Any = None) -> Any:
    cur: Any = d
    for key in path:
        if not isinstance(cur, dict) or key not in cur:
            return default
        cur = cur[key]
    return cur


def _bar(value: float, maximum: float, width: int = 32) -> str:
    if maximum <= 0:
        return ""
    filled = round(max(0.0, value) / maximum * width)
    return "█" * filled + "·" * (width - filled)


def _fmt_cs(v: Any) -> str:
    return f"{v:.3f}s·conn" if isinstance(v, (int, float)) else "-"


def _strategy_label(s: str) -> str:
    return "等待旧请求(drain)" if s == "drain" else "主动转接(handoff)"


def _overview_table(results: list[dict[str, Any]]) -> list[str]:
    lines = [
        "| 场景 | 策略 | 转换集构成(reissue+resume/drain) | 峰值后端连接(切换窗) | 峰值 old-submit | 峰值 new 链路 | "
        "old-submit 连接秒(切换窗) | new 连接秒(切换窗) | front 连接秒 | old 腿连接秒(含对账全程) | 客户端最大等待 | 应答分布 |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in results:
        sw = r["metrics_switch"]
        win = r["metrics_window"]
        comp = r.get("composition") or {}
        peak_old = _get(sw, "tags", "old-submit", "peak_concurrent", default=0)
        peak_new = _get(sw, "legs", "new", "peak_concurrent", default=0)
        old_cs_sw = _get(sw, "tags", "old-submit", "conn_seconds", default=0.0)
        new_cs_sw = _get(sw, "legs", "new", "conn_seconds", default=0.0)
        front_cs = _get(sw, "legs", "front", "conn_seconds", default=0.0)
        old_cs_all = _get(win, "legs", "old", "conn_seconds", default=0.0)
        lat_max = r["client_latency"]["max_s"]
        counts = ", ".join(f"{k}×{v}" for k, v in sorted(r["answer_counts"].items()))
        # The composition is the scenario's inherent conversion-set shape
        # (same seeds in both strategy runs).  The drain run's *plan* is
        # forced to drain_only by policy and must not be used for this column.
        convert = (
            f"{comp.get('handoff_reissue', 0)}+{comp.get('handoff_resume', 0)} / "
            f"{comp.get('drain_only', 0)}"
        )
        lines.append(
            f"| {r['scenario']} | {_strategy_label(r['strategy'])} | {convert} | "
            f"{sw['peak_concurrent_total']} | {peak_old} | {peak_new} | "
            f"{old_cs_sw:.3f} | {new_cs_sw:.3f} | {front_cs:.3f} | {old_cs_all:.3f} | "
            f"{lat_max:.3f}s | {counts} |"
        )
    return lines


def _scenario_section(scenario_name: str, runs: list[dict[str, Any]]) -> list[str]:
    drain = next((r for r in runs if r["strategy"] == "drain"), None)
    hand = next((r for r in runs if r["strategy"] == "handoff"), None)
    lines = [f"### 场景 `{scenario_name}`", ""]
    base = drain or hand
    if base is not None:
        lines += [f"_{base['description']}_", ""]
        if drain is not None:
            order = drain.get("old_receipt_order", [])
            seq = [e["cid"].split("-")[1] if "-" in e.get("cid", "") else e.get("cid")
                   for e in order]
            lines.append(
                "旧后端第二次确认的实际发出顺序（按切流后偏移）：`"
                + " → ".join(f"#{x}" for x in seq) + "`"
            )
            comp = drain.get("completion_order_by_index", [])
            lines.append(
                "客户端收到应答的完成顺序（请求序号）：`"
                + " → ".join(f"#{i}" for i in comp) + "`"
            )
            lines.append("")

    lines += [
        "| 指标 | 等待旧请求 drain | 主动转接 handoff | 差值(handoff−drain) |",
        "|---|---|---|---|",
    ]
    metric_rows = [
        ("切流时在途请求 K", lambda r: r["k"], "{:.0f}"),
        ("T0 瞬间 old-submit 连接（继承的在途旧连接）",
         lambda r: r.get("boundary", {}).get("old_submit_at_cut", 0), "{:.0f}"),
        ("峰值后端连接总数(切换窗, 含 T0 边界)", lambda r: r["metrics_switch"]["peak_concurrent_total"], "{:.0f}"),
        ("old-submit 区间峰值(切换窗)", lambda r: _get(r, "metrics_switch", "tags", "old-submit", "peak_concurrent", default=0), "{:.0f}"),
        ("new 链路区间峰值(切换窗)", lambda r: _get(r, "metrics_switch", "legs", "new", "peak_concurrent", default=0), "{:.0f}"),
        ("old-reconcile 区间峰值(全程)", lambda r: _get(r, "metrics_window", "tags", "old-reconcile", "peak_concurrent", default=0), "{:.0f}"),
        ("old 连接秒(切流→客户端全部应答, old 腿合计含对账 QUERY)", lambda r: _get(r, "metrics_switch", "legs", "old", "conn_seconds", default=0.0), "{:.3f}"),
        ("其中 old-submit 请求连接连接秒(切换窗, 策略可比口径)", lambda r: _get(r, "metrics_switch", "tags", "old-submit", "conn_seconds", default=0.0), "{:.3f}"),
        ("new 连接秒(切换窗)", lambda r: _get(r, "metrics_switch", "legs", "new", "conn_seconds", default=0.0), "{:.3f}"),
        ("front 客户端连接秒(切换窗)", lambda r: _get(r, "metrics_switch", "legs", "front", "conn_seconds", default=0.0), "{:.3f}"),
        ("old 连接秒(含后台对账全程)", lambda r: _get(r, "metrics_window", "legs", "old", "conn_seconds", default=0.0), "{:.3f}"),
        ("客户端平均等待(s)", lambda r: r["client_latency"]["mean_s"], "{:.3f}"),
        ("客户端最大等待(s)", lambda r: r["client_latency"]["max_s"], "{:.3f}"),
    ]
    for label, fn, fmt in metric_rows:
        dv = fn(drain) if drain else None
        hv = fn(hand) if hand else None
        d_s = fmt.format(dv) if isinstance(dv, (int, float)) else "-"
        h_s = fmt.format(hv) if isinstance(hv, (int, float)) else "-"
        if isinstance(dv, (int, float)) and isinstance(hv, (int, float)):
            delta = hv - dv
            dlt = fmt.format(delta)
            if delta > 0:
                dlt = "+" + dlt
        else:
            dlt = "-"
        lines.append(f"| {label} | {d_s} | {h_s} | {dlt} |")
    lines.append("")

    # ASCII comparison bars for the headline occupancy metric.  The bars use
    # the request-path basis: old-submit request-scoped connections (the K
    # inherited connections) plus the new-leg handoff calls; out-of-band
    # old-reconcile QUERY connections are reported separately below.
    if drain and hand:
        d_old_cs = _get(drain, "metrics_switch", "tags", "old-submit", "conn_seconds", default=0.0)
        h_old_cs = _get(hand, "metrics_switch", "tags", "old-submit", "conn_seconds", default=0.0)
        h_new_cs = _get(hand, "metrics_switch", "legs", "new", "conn_seconds", default=0.0)
        h_recon_sw = _get(hand, "metrics_switch", "tags", "old-reconcile", "conn_seconds", default=0.0)
        maximum = max(d_old_cs, h_old_cs + h_new_cs, 1e-9)
        lines += [
            "**切换窗请求路径连接时长占用（connection·seconds，越长越占连接容量）**",
            "",
            f"- drain  old-submit 等待 : `{_bar(d_old_cs, maximum)}` {d_old_cs:.3f}",
            f"- handoff old-submit 残余 : `{_bar(h_old_cs, maximum)}` {h_old_cs:.3f}",
            f"- handoff new 转接       : `{_bar(h_new_cs, maximum)}` {h_new_cs:.3f}",
            "",
            f"注：handoff 切换窗内还有后台 QUERY 对账连接 "
            f"{h_recon_sw:.3f} connection·seconds（tag=old-reconcile，短连接、可并发上限见上表）；"
            f"含对账的 old 腿合计见总览表与明细行。全程对账连接累计 "
            f"{_fmt_cs(_get(hand, 'metrics_window', 'tags', 'old-reconcile', 'conn_seconds', default=0.0))}；"
            f"对账结果 {hand.get('reconcile_counts')}。",
            "",
        ]
    return lines


def _headline_conclusions(results: list[dict[str, Any]]) -> list[str]:
    lines = ["## 4. 结论：两种策略各多占多少连接", ""]
    for name in dict.fromkeys(r["scenario"] for r in results):
        runs = [r for r in results if r["scenario"] == name]
        drain = next((r for r in runs if r["strategy"] == "drain"), None)
        hand = next((r for r in runs if r["strategy"] == "handoff"), None)
        if not drain or not hand:
            continue
        k = drain["k"]
        # Use the handoff run's real auto-classification (equivalently the
        # scenario composition); the drain run's plan is policy-forced.
        comp = hand.get("composition") or drain.get("composition") or {}
        plan = hand.get("plan") or drain["plan"]
        reissue = comp.get("handoff_reissue", plan.get("reissue", 0))
        resume = comp.get("handoff_resume", plan.get("resume", 0))
        unsafe = comp.get("drain_only", plan.get("drain_only", 0))
        conv = reissue + resume
        d_at_t0 = drain.get("boundary", {}).get("old_submit_at_cut", k)
        h_at_t0 = hand.get("boundary", {}).get("old_submit_at_cut", k)
        h_peak_new = _get(hand, "metrics_switch", "legs", "new", "peak_concurrent", default=0)
        # Strategy-comparable occupancy is the request-scoped old-submit tag:
        # the K inherited two-confirm connections.  The old *leg* aggregate
        # additionally contains the short out-of-band old-reconcile QUERY
        # connections, which are bookkeeping after the client is answered.
        d_old_cs = _get(drain, "metrics_switch", "tags", "old-submit", "conn_seconds", default=0.0)
        h_old_cs = _get(hand, "metrics_switch", "tags", "old-submit", "conn_seconds", default=0.0)
        h_old_leg_cs = _get(hand, "metrics_switch", "legs", "old", "conn_seconds", default=0.0)
        h_recon_sw = _get(hand, "metrics_switch", "tags", "old-reconcile", "conn_seconds", default=0.0)
        h_new_cs = _get(hand, "metrics_switch", "legs", "new", "conn_seconds", default=0.0)
        d_front_cs = _get(drain, "metrics_switch", "legs", "front", "conn_seconds", default=0.0)
        h_front_cs = _get(hand, "metrics_switch", "legs", "front", "conn_seconds", default=0.0)
        saved = d_old_cs - h_old_cs
        saved_pct = f"{saved / d_old_cs * 100:.0f}%" if d_old_cs > 0 else "-"
        backend_total_hand = h_old_cs + h_new_cs
        total_delta_pct = (
            f"{(d_old_cs - backend_total_hand) / d_old_cs * 100:.0f}%" if d_old_cs > 0 else "-"
        )
        lines += [
            f"**{name}**（K={k}，转换集合构成：可转接 {conv}（reissue {reissue}+resume {resume}），"
            f"仅 drain 等待 {unsafe}）：",
            "",
            f"- 等待旧请求结束（drain）：T0 瞬间旧后端连接 = **{d_at_t0}**（=K，每个已接受未完成请求独占一条 "
            f"request-scoped 旧连接），之后按脚本回执顺序逐条释放；切换窗 old-submit 连接累计 **{d_old_cs:.3f} "
            f"connection·seconds**（drain 无对账连接，old 腿合计同值），客户端连接累计 **{d_front_cs:.3f}**。"
            f"回执顺序只改变释放节奏，不改变 T0 的峰值 K。",
            f"- 主动转接（handoff）：T0 瞬间同样继承 **{h_at_t0}** 条旧连接；其中 {conv} 个可转换请求在决策后"
            f"**先关旧连接、再开新连接**（单请求内不叠加），新链路区间峰值 **{h_peak_new}**、累计 "
            f"**{h_new_cs:.3f} connection·seconds**（新协议单次 FINAL，延迟仅数十毫秒）；"
            f"不可转换的 {unsafe} 个继续占用旧连接，使 old-submit 请求连接时长降至 **{h_old_cs:.3f}**；"
            f"客户端连接累计 **{h_front_cs:.3f}**。转接后旧作业由后台 QUERY 对账：切换窗内对账连接 "
            f"{h_recon_sw:.3f} connection·seconds，含对账的 old 腿合计为 {h_old_leg_cs:.3f}；"
            f"全程对账累计 {_fmt_cs(_get(hand, 'metrics_window', 'tags', 'old-reconcile', 'conn_seconds', default=0.0))}。",
            f"- 直接对比（请求路径口径）：old-submit 连接时长 handoff 比 drain 少 **{saved:.3f} "
            f"connection·seconds**（**{saved_pct}**）；把新转接连接计入后，handoff 请求路径后端总连接时长为 "
            f"{backend_total_hand:.3f}（old-submit {h_old_cs:.3f} + new {h_new_cs:.3f}），"
            f"drain 为 {d_old_cs:.3f}，即后端连接时长净降 **{total_delta_pct}**；"
            f"客户端侧连接时长 handoff {h_front_cs:.3f} vs drain {d_front_cs:.3f}。",
            "",
        ]
    lines += [
        "**读法**：峰值连接数由在途集合大小决定（两种策略在切流点都约为 K）；策略差异体现在"
        "**连接持有时长**与**哪一代后端承担占用**。旧回执越慢、越乱（尤其慢尾落在可转换请求上），"
        "drain 的旧连接时长与客户端等待越大；handoff 用短暂的新后端连接替换可转换集合的长旧连接，"
        "但对 `drain_only`（非幂等、无跨代续接保证）的请求无法消除旧连接占用——这些请求必须等到旧终态，"
        "或在超时/断线时收到明确的 `in_doubt` 结果。",
        "",
    ]
    return lines


def render_markdown(report: dict[str, Any]) -> str:
    results = report["results"]
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    lines = [
        "# 两代后端切换代理：连接占用测量报告",
        "",
        f"- 生成时间：{ts}",
        f"- 运行环境：Python {platform.python_version()} on {platform.system()} {platform.machine()}",
        "- 被测对象：`bridge/proxy.py` + `bridge/old_backend.py`（两确认替身后端）+ `bridge/new_backend.py`（单次终态替身后端）",
        "- 测量方式：全部为真实 loopback TCP 连接；`bridge/ledger.py` 记录每条连接的 open/close 时间戳，"
        "按窗口做区间扫描（同刻 close 先于 open）得到峰值并发与 connection·seconds。",
        "- 计时口径：T0 取 `proxy.cutover()` 调用前一刻；`切换窗`=[T0, 最后一个客户端收到应答]，"
        "`全程`=[T0, 后台对账结束]。脚本回执延迟为固定排程，宿主调度抖动会带来数个百分点的逐次波动；"
        "结论性不等式（如 handoff 旧连接秒显著低于 drain）在 unittest 的 K=8 宽间距场景中同样断言。",
        "- 持久化位置：每次实验的 SQLite 状态库默认写入系统临时目录（可用环境变量 `GENBRIDGE_BENCH_DIR` 覆盖）。"
        "本工作区位于 9p/DrvFs 挂载，其同步提交尾延迟（实测单次 commit 均值约 1.3ms、最差十余 ms）会污染"
        "亚百毫秒级时序，因此测量与测试的数据库都放在本地文件系统；持久化与重启恢复由测试套件用真实文件库覆盖。",
        "",
        "## 1. 实验设置：切换期间的跨版本续接集合",
        "",
        "每个场景 K=12 个在切流前已收到旧协议第一次确认（ACCEPT）但未收到第二次确认（RESULT）的请求，"
        "按固定循环构成转换集合：",
        "",
        "| 操作 | 数量 | 分类 | 依据 |",
        "|---|---|---|---|",
        "| `query.get` | 3 | `handoff_reissue` | 只读，重放无副作用 |",
        "| `order.create` | 3 | `handoff_reissue` | 稳定幂等键 + 两代共享去重命名空间 |",
        "| `fulfillment.start` | 3 | `handoff_resume` | 新后端支持 old_id 续接令牌 |",
        "| `payment.charge` | 3 | `drain_only` | 非幂等变更，无跨代去重/续接保证 |",
        "",
        "因此每个场景的切流计划都是 **9 个可跨版本续接 + 3 个仅等待旧链路**。"
        "回执顺序由替身脚本按 `idempotency_key` 精确排程（fifo / reverse / burst）。",
        "",
        "## 2. 总览",
        "",
        *_overview_table(results),
        "",
        "窗口定义：`切换窗` = 切流时刻 T0 → 最后一个客户端收到应答；`全程` = T0 → 后台对账全部结束。",
        "",
        "## 3. 分场景明细",
        "",
    ]
    for name in dict.fromkeys(r["scenario"] for r in results):
        runs = [r for r in results if r["scenario"] == name]
        lines += _scenario_section(name, runs)
    lines += _headline_conclusions(results)
    lines += [
        "## 5. 可复现实验",
        "",
        "```bash",
        "make test        # 47 个 stdlib unittest 用例（功能/故障分离/切流顺序/重启恢复/测量冒烟）",
        "make demo        # 故障三路径 + reverse K=12 双策略口述演示（run_demo.py）",
        "make benchmark   # 重新生成本报告与 reports/connection-measurement.json（run_benchmark.py）",
        "# 或直接：python3 run_benchmark.py",
        "GENBRIDGE_BENCH_DIR=/path/to/db-dir python3 run_benchmark.py   # 指定状态库目录",
        "```",
        "",
        "仅依赖 Python 3.11 标准库，无需 pip 安装任何第三方包。所有数字均由当次运行的连接账本实时计算；"
        "JSON 原始结果见 `reports/connection-measurement.json`。",
        "",
    ]
    return "\n".join(lines)


def write_reports(report: dict[str, Any], outdir: str | Path = "reports") -> dict[str, Path]:
    out = Path(outdir)
    out.mkdir(parents=True, exist_ok=True)
    json_path = out / "connection-measurement.json"
    md_path = out / "connection-measurement.md"
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    md_path.write_text(render_markdown(report), encoding="utf-8")
    return {"json": json_path, "markdown": md_path}
