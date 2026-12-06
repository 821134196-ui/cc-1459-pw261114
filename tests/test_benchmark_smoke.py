"""Benchmark harness smoke + Markdown/JSON report rendering on a small scenario."""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from bridge.benchmark import run_all, run_scenario
from bridge.report import render_markdown, write_reports
from bridge.scenarios import build_scenario
from tests._stack import AsyncTestCase


class BenchmarkSmokeTests(AsyncTestCase):
    async def test_run_scenario_both_strategies_and_report_render(self) -> None:
        workdir = Path(tempfile.mkdtemp(prefix="genbridge-bench-test-"))
        scenario = build_scenario(
            "ut-report", k=4, ordering="fifo",
            base_delay=0.05, rank_step=0.05, new_delay=0.02,
        )
        drain = await run_scenario(
            scenario, "drain", workdir,
            reconcile_interval=0.01, reconcile_max_delay=0.05, reconcile_deadline_s=1.0,
        )
        hand = await run_scenario(
            scenario, "handoff", workdir,
            reconcile_interval=0.01, reconcile_max_delay=0.05, reconcile_deadline_s=1.0,
        )
        for result in (drain, hand):
            self.assertEqual(result["k"], 4)
            self.assertEqual(len(result["answers"]), 4)
            self.assertTrue(all(a.get("ok") for a in result["answers"]))
            self.assertIn("metrics_switch", result)
            self.assertIn("metrics_window", result)
            self.assertGreaterEqual(result["metrics_switch"]["peak_concurrent_total"], 4)
            self.assertIn("composition", result)

        # K=4 is exactly one PATTERN cycle: 1 reissue read + 1 keyed reissue +
        # 1 resume + 1 drain-only.
        self.assertEqual(hand["composition"],
                         {"handoff_reissue": 2, "handoff_resume": 1, "drain_only": 1})
        self.assertEqual(hand["answer_counts"], {
            "new-handoff:OK_NEW_HANDOFF": 2,
            "new-resume:OK_NEW_RESUME": 1,
            "old:OK_OLD_SECOND_CONFIRM": 1,
        })
        self.assertEqual(hand["reconcile_counts"]["done"], 3)

        report = {"results": [drain, hand]}
        md = render_markdown(report)
        self.assertIn("ut-report", md)
        self.assertIn("转换集合构成", md)
        # The composition fix must never render the drain run's forced plan as
        # "可转接 0" for the scenario conclusions.
        self.assertNotIn("可转接 0", md)
        self.assertIn("可转接 3（reissue 2+resume 1）", md)

        outdir = Path(tempfile.mkdtemp(prefix="genbridge-report-"))
        paths = write_reports(report, outdir)
        self.assertTrue(paths["json"].exists())
        self.assertTrue(paths["markdown"].exists())
        loaded = json.loads(paths["json"].read_text(encoding="utf-8"))
        self.assertEqual(len(loaded["results"]), 2)
        self.assertIn("# 两代后端切换代理", paths["markdown"].read_text(encoding="utf-8"))

    async def test_run_all_with_single_small_scenario(self) -> None:
        workdir = Path(tempfile.mkdtemp(prefix="genbridge-runall-"))
        scenario = build_scenario("ut-runall", k=4, ordering="burst")
        report = await run_all(
            workdir, scenarios=[scenario], strategies=("drain", "handoff"),
        )
        self.assertEqual(len(report["results"]), 2)
        self.assertEqual({r["strategy"] for r in report["results"]}, {"drain", "handoff"})
        for r in report["results"]:
            self.assertTrue(all(a.get("ok") for a in r["answers"]))


if __name__ == "__main__":
    unittest.main()
