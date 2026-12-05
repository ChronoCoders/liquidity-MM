"""Validate paper-only strategy sensitivity, price-contact diagnostics and fail-closed replay."""

from __future__ import annotations

import csv
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from liquidity_mm.cli import main
from liquidity_mm.config import Config
from liquidity_mm.engine import MakerEngine
from liquidity_mm.model import (
    BookLevel,
    D,
    ExternalTrade,
    MarketTick,
    Side,
    record_json,
)
from liquidity_mm.sweep import parse_grid, run_parameter_sweep

START = datetime(2026, 12, 1, tzinfo=timezone.utc)


def paper_config() -> Config:
    return Config(
        initial_quote=D("1000"),
        initial_base=D("0.05"),
        target_base=D("0.05"),
        max_base=D("0.5"),
        base_order_amount=D("0.01"),
        max_order_notional=D("100"),
        min_order_notional=D("0.5"),
        max_fill_participation=D("1"),
        quote_refresh_bps=D("10000"),
        min_quote_lifetime_seconds=0,
        max_market_spread_bps=D("300"),
    )


def observed(
    index: int,
    *,
    best_bid="99",
    best_ask="101",
    taker=None,
    trade_price=None,
    status="complete",
) -> MarketTick:
    bid = D(best_bid)
    ask = D(best_ask)
    bids = tuple(BookLevel(bid - D(i), D("0.2")) for i in range(3))
    asks = tuple(BookLevel(ask + D(i), D("0.2")) for i in range(3))
    trades = ()
    if taker is not None:
        trades = (
            ExternalTrade(
                f"trade-{index}",
                START + timedelta(seconds=index * 5 - 1),
                taker,
                D(trade_price),
                D("0.2"),
            ),
        )
    buys = [t for t in trades if t.taker_side is Side.BUY]
    sells = [t for t in trades if t.taker_side is Side.SELL]
    return MarketTick(
        START + timedelta(seconds=index * 5),
        "BTC/USDT",
        bid,
        ask,
        external_buy_base=sum((t.quantity for t in buys), D(0)),
        external_sell_base=sum((t.quantity for t in sells), D(0)),
        external_buy_high=max((t.price for t in buys), default=None),
        external_sell_low=min((t.price for t in sells), default=None),
        trade_feed_status=status,
        external_trades=trades,
        book_bids=bids,
        book_asks=asks,
    )


def test_ticks() -> list[MarketTick]:
    return [
        observed(0),
        observed(1, taker=Side.SELL, trade_price="99"),
        observed(2, taker=Side.BUY, trade_price="102"),
        observed(3, best_bid="100", best_ask="102"),
    ]


class ExecutionDiagnosticsTests(unittest.TestCase):
    def test_price_contacts_and_full_paper_fills(self):
        engine = MakerEngine(
            paper_config(), require_verified_flow=True, queue_model=True
        )
        for tick in test_ticks():
            engine.on_tick(tick)
        report = engine.report()
        diag = report["execution_diagnostics"]
        self.assertEqual(diag["public_trade_events"], 2)
        self.assertEqual(diag["price_reached"], 2)
        self.assertEqual(diag["paper_fill_events"], 2)
        self.assertEqual(report["paper_fills_count"], 2)
        self.assertEqual(D(report["pnl_reconciliation_error_quote"]), D(0))

    def test_unreached_quote_is_not_counted_as_queue_blocked(self):
        engine = MakerEngine(
            paper_config(), require_verified_flow=True, queue_model=True
        )
        for tick in [observed(0), observed(1, taker=Side.SELL, trade_price="100")]:
            engine.on_tick(tick)
        diag = engine.report()["execution_diagnostics"]
        self.assertEqual(diag["public_trade_events"], 1)
        self.assertEqual(diag["price_not_reached"], 1)
        self.assertGreater(D(engine.report()["price_miss_distance_bps_median"]), D("0"))
        self.assertEqual(diag.get("price_reached", 0), 0)
        self.assertEqual(engine.broker.queue_blocked_events, 0)

    def test_before_order_creation_does_not_count_price_contact(self):
        engine = MakerEngine(
            paper_config(), require_verified_flow=True, queue_model=True
        )
        first = observed(0)
        engine.on_tick(first)
        original = observed(1, taker=Side.SELL, trade_price="99")
        stale = replace(
            original,
            external_trades=(replace(original.external_trades[0], timestamp=START),),
        )
        engine.on_tick(stale)
        diag = engine.report()["execution_diagnostics"]
        self.assertEqual(diag["not_after_quote_creation"], 1)
        self.assertEqual(diag.get("price_reached", 0), 0)

    def test_reprice_lifetime_is_measured_by_engine_events(self):
        config = replace(paper_config(), quote_refresh_bps=D("1"))
        e = MakerEngine(config, require_verified_flow=True, queue_model=True)
        e.on_tick(observed(0))
        e.on_tick(observed(1, best_bid="100", best_ask="102"))
        report = e.report()
        self.assertEqual(report["cancel_reason_counts"].get("reprice"), 2)
        self.assertEqual(report["reprice_lifetime_median_seconds"], 5.0)
        self.assertEqual(report["reprice_lifetime_samples"], 2)

    def test_noncomplete_trade_flow_is_not_counted_as_verified(self):
        e = MakerEngine(paper_config(), require_verified_flow=True, queue_model=True)
        e.on_tick(observed(0, status="bootstrap"))
        self.assertEqual(e.report()["execution_diagnostics"], {})
        self.assertEqual(e.report()["paper_fills_count"], 0)

    def test_small_price_contact_has_minimum_step_reason(self):
        # Keep price contact true and queue depleted; participation rounds to zero.
        from liquidity_mm.broker import PaperBroker
        from liquidity_mm.model import Quote

        config = replace(
            paper_config(), amount_step=D("0.001"), max_fill_participation=D("0.1")
        )
        broker = PaperBroker(config, queue_model=True)
        original = observed(0)
        quote = Quote(Side.BUY, D("98"), D("0.01"))
        order = broker.place(quote, original)
        self.assertIsNotNone(order)
        order.queue_ahead_base = D("0")
        order.queue_better_base = D("0")
        order.queue_same_base = D("0")
        trade = ExternalTrade(
            "small", START + timedelta(seconds=4), Side.SELL, D("98"), D("0.0009")
        )
        tick = replace(
            observed(1),
            external_trades=(trade,),
            external_buy_base=D("0"),
            external_sell_base=trade.quantity,
            external_sell_low=trade.price,
        )
        self.assertEqual(broker.process_external_flow(tick), [])
        self.assertEqual(broker.execution_diagnostics["price_reached"], 1)
        self.assertEqual(broker.execution_diagnostics["below_quantity_step"], 1)
        self.assertEqual(broker.execution_diagnostics.get("paper_fill_events", 0), 0)

    def test_price_contact_gate_sum_is_exhaustive(self):
        engine = MakerEngine(
            paper_config(), require_verified_flow=True, queue_model=True
        )
        for tick in test_ticks():
            engine.on_tick(tick)
        diag = engine.report()["execution_diagnostics"]
        terminal = sum(
            diag.get(key, 0)
            for key in (
                "queue_unknown",
                "queue_not_consumed",
                "below_quantity_step",
                "balance_or_inventory_guard",
                "paper_fill_events",
            )
        )
        self.assertEqual(diag["price_reached"], terminal)


class SweepTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.source = self.folder / "input.jsonl"
        self.source.write_text(
            "".join(json.dumps(record_json(asdict(t))) + "\n" for t in test_ticks()),
            encoding="utf-8",
        )
        self.output = self.folder / "output"

    def test_sweep_baseline_and_comparisons_from_exact_same_data(self):
        results = run_parameter_sweep(
            paper_config(),
            filename=self.source,
            out=self.output,
            spread_grid="12,500",
            refresh_grid="10000",
            lifetime_grid="0",
        )
        self.assertEqual(results["scenario_count"], 2)
        self.assertEqual(
            results["source_sha256"],
            hashlib.sha256(self.source.read_bytes()).hexdigest(),
        )
        baseline = results["baseline"]
        self.assertEqual(baseline["trade_price_contacts"], 2)
        self.assertEqual(baseline["paper_fills"], 2)
        self.assertEqual(baseline["paper_fill_trade_events"], 2)
        self.assertTrue(baseline["price_contact_gate_accounted"])
        self.assertEqual(baseline["below_quantity_step"], 0)
        self.assertEqual(baseline["balance_or_inventory_guard"], 0)
        self.assertEqual(results["scenarios_with_paper_fill"], 1)
        self.assertEqual(D(baseline["pnl_reconciliation_error_quote"]), 0)
        wide = next(
            row for row in results["scenarios"] if row["half_spread_bps"] == "500"
        )
        self.assertEqual(wide["trade_price_contacts"], 0)
        self.assertEqual(wide["trades_not_reaching_quote"], 2)
        self.assertEqual(wide["paper_fills"], 0)
        self.assertTrue(wide["price_contact_gate_accounted"])
        self.assertGreater(D(wide["price_miss_distance_bps_median"]), D("0"))
        self.assertTrue((self.output / "sweep.json").is_file())
        with (self.output / "sweep.csv").open(newline="") as handle:
            rows = list(csv.DictReader(handle))
            self.assertEqual(len(rows), 2)
            self.assertIn("below_quantity_step", rows[0])
            self.assertIn("queue_consumed_base", rows[0])
        self.assertEqual(self.source.read_bytes().count(b"\n"), 4)

    def test_sweep_exports_substep_contact_blocker(self):
        initial = observed(0)
        later = observed(1, taker=Side.SELL, trade_price="99.88")
        small_trade = replace(later.external_trades[0], quantity=D("0.00009"))
        later = replace(
            later,
            external_trades=(small_trade,),
            external_sell_base=small_trade.quantity,
        )
        self.source.write_text(
            "".join(
                json.dumps(record_json(asdict(t))) + "\n" for t in (initial, later)
            ),
            encoding="utf-8",
        )
        config = replace(
            paper_config(), amount_step=D("0.00001"), max_fill_participation=D("0.1")
        )
        result = run_parameter_sweep(
            config,
            filename=self.source,
            out=self.output,
            spread_grid="12",
            refresh_grid="10000",
            lifetime_grid="0",
        )
        baseline = result["baseline"]
        self.assertEqual(result["scenarios_with_below_step_contacts"], 1)
        self.assertEqual(baseline["trade_price_contacts"], 1)
        self.assertEqual(baseline["below_quantity_step"], 1)
        self.assertEqual(baseline["queue_not_consumed"], 0)
        self.assertEqual(baseline["paper_fills"], 0)
        self.assertTrue(baseline["price_contact_gate_accounted"])
        with (self.output / "sweep.csv").open(newline="") as f:
            row = next(csv.DictReader(f))
        self.assertEqual(row["below_quantity_step"], "1")

    def test_baseline_is_added_to_grid_and_deterministic(self):
        c = paper_config()
        kwargs = dict(
            filename=self.source,
            spread_grid="500",
            refresh_grid="1",
            lifetime_grid="15",
        )
        first = run_parameter_sweep(c, out=self.output, **kwargs)
        second = run_parameter_sweep(c, out=self.folder / "other-output", **kwargs)
        self.assertEqual(first, second)
        self.assertEqual(len([r for r in first["scenarios"] if r["baseline"]]), 1)
        self.assertEqual(first["scenario_count"], 8)

    def test_unsafe_parameter_grids_rejected(self):
        for raw in ["", "NaN", "Infinity", "-1", "1,", "1,,2", "2000", "1" * 25]:
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                parse_grid(raw, name="spread", baseline=D("12"), upper=D("1000"))
        with self.assertRaises(ValueError):
            parse_grid(
                "2.5", name="lifetime", baseline=D("2"), upper=D("600"), integer=True
            )
        with self.assertRaises(ValueError):
            run_parameter_sweep(
                paper_config(),
                filename=self.source,
                out=self.output,
                spread_grid="1,2,3,4,5,6,7,8",
                refresh_grid="1,2,3",
                lifetime_grid="1,2,3",
            )
        self.assertFalse(self.output.exists())

    def test_rejects_nonempty_or_source_directory_output(self):
        self.output.mkdir()
        (self.output / "marker").write_text("unchanged", encoding="utf-8")
        with self.assertRaises(ValueError):
            run_parameter_sweep(paper_config(), filename=self.source, out=self.output)
        self.assertEqual((self.output / "marker").read_text(), "unchanged")
        with self.assertRaises(ValueError):
            run_parameter_sweep(paper_config(), filename=self.source, out=self.folder)

    def test_rejects_missing_depth_or_partial_flow_before_writing(self):
        for bad in [
            replace(test_ticks()[1], book_bids=None, book_asks=None),
            replace(test_ticks()[1], trade_feed_status="partial"),
        ]:
            items = test_ticks()
            items[1] = bad
            self.source.write_text(
                "".join(json.dumps(record_json(asdict(t))) + "\n" for t in items),
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                run_parameter_sweep(
                    paper_config(),
                    filename=self.source,
                    out=self.output,
                    spread_grid="12",
                    refresh_grid="10000",
                    lifetime_grid="0",
                )
            self.assertFalse(self.output.exists())

    def test_captured_run_requires_audited_finalized_files(self):
        captured = self.folder / "capture"
        captured.mkdir()
        source = captured / "market_ticks.jsonl"
        source.write_bytes(self.source.read_bytes())
        with self.assertRaises(ValueError):
            run_parameter_sweep(
                paper_config(),
                filename=source,
                out=self.output,
                spread_grid="12",
                refresh_grid="10000",
                lifetime_grid="0",
            )
        (captured / "events.jsonl").write_text('{"event":"data_error"}\n')
        (captured / "report.json").write_text(
            '{"mode":"PAPER_ONLY","halt_reason":null}'
        )
        with self.assertRaises(ValueError):
            run_parameter_sweep(
                paper_config(),
                filename=source,
                out=self.output,
                spread_grid="12",
                refresh_grid="10000",
                lifetime_grid="0",
            )
        self.assertFalse(self.output.exists())

    def test_cli_sweep_paper_only(self):
        code = main(
            [
                "sweep",
                "--file",
                str(self.source),
                "--out",
                str(self.output),
                "--half-spread-grid-bps",
                "12,500",
                "--refresh-grid-bps",
                "1",
                "--lifetime-grid-seconds",
                "0",
            ]
        )
        self.assertEqual(code, 0)
        data = json.loads((self.output / "sweep.json").read_text())
        self.assertEqual(data["mode"], "PAPER_ONLY")
        self.assertGreaterEqual(data["scenario_count"], 2)


if __name__ == "__main__":
    unittest.main()
