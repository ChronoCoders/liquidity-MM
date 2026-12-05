"""Internal consistency checks raise instead of passing silently."""

import tempfile
from typing import Any
import unittest
from pathlib import Path
from unittest.mock import patch

from liquidity_mm import backtest, queue_audit, sweep
from liquidity_mm.model import D

from test_queue_audit import config, save_ticks, ticks


class InvariantCheckTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.source = self.root / "sample.jsonl"
        save_ticks(self.source, ticks())

    def test_backtest_without_scenarios_raises(self) -> None:
        with patch.object(backtest, "parse_fee_grid", return_value=()):
            with self.assertRaisesRegex(ValueError, "at least one scenario"):
                backtest.run_backtest(
                    config(), filename=self.source, out=self.root / "bt"
                )

    def test_sweep_with_two_baselines_raises(self) -> None:
        baseline = config().half_spread_bps
        grids = iter(
            [
                (baseline, baseline),
                (config().quote_refresh_bps,),
                (D(config().min_quote_lifetime_seconds),),
            ]
        )
        with patch.object(sweep, "parse_grid", side_effect=lambda *a, **k: next(grids)):
            with self.assertRaisesRegex(ValueError, "exactly one baseline"):
                sweep.run_parameter_sweep(
                    config(), filename=self.source, out=self.root / "sw"
                )

    def run_audit_with_trace_edit(
        self, drop_event: str, drop_outcome: str | None
    ) -> None:
        real_run_one = queue_audit._run_one

        def edited(*args: Any, **kwargs: Any) -> Any:
            engine, history, last = real_run_one(*args, **kwargs)
            trace = engine.broker.queue_trace
            for index, row in enumerate(trace):
                if row["event"] == drop_event and (
                    drop_outcome is None or row.get("outcome") == drop_outcome
                ):
                    if drop_outcome is None:
                        del trace[index]
                    else:
                        row["outcome"] = "price_not_reached"
                    break
            return engine, history, last

        with patch.object(queue_audit, "_run_one", side_effect=edited):
            queue_audit.run_queue_audit(
                config(),
                filename=self.source,
                out=self.root / "qa",
                half_spread_bps="100",
                refresh_bps="10000",
                minimum_lifetime_seconds=0,
            )

    def test_queue_audit_missing_trade_row_raises(self) -> None:
        with self.assertRaisesRegex(ValueError, "every public trade"):
            self.run_audit_with_trace_edit("public_trade", None)

    def test_queue_audit_relabelled_contact_raises(self) -> None:
        with self.assertRaisesRegex(ValueError, "every price contact"):
            self.run_audit_with_trace_edit("public_trade", "queue_not_consumed")


if __name__ == "__main__":
    unittest.main()
