"""Backtest determinism, fee sensitivity, and exact Decimal attribution tests."""

from __future__ import annotations

from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer
import threading
from urllib.request import urlopen
import csv
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from liquidity_mm.backtest import parse_fee_grid, parse_adverse_cost_grid, run_backtest
from liquidity_mm.cli import main
from liquidity_mm.config import Config
from liquidity_mm.dashboard import state_for_tick, make_handler
from liquidity_mm.engine import MakerEngine
from liquidity_mm.model import (
    BookLevel,
    D,
    ExternalTrade,
    MarketTick,
    Side,
    record_json,
)


T0 = datetime(2026, 12, 1, tzinfo=timezone.utc)


def fixture_config(*, cost_basis=None, maker_fee=D("2")):
    return Config(
        initial_quote=D("1000"),
        initial_base=D("0.05"),
        target_base=D("0.05"),
        max_base=D("0.5"),
        base_order_amount=D("0.01"),
        max_order_notional=D("100"),
        min_order_notional=D("0.50"),
        max_fill_participation=D("1"),
        quote_refresh_bps=D("10000"),
        min_quote_lifetime_seconds=0,
        max_market_spread_bps=D("300"),
        maker_fee_bps=maker_fee,
        initial_base_cost_per_unit=cost_basis,
    )


def market(index: int, *, mid: int = 100, side=None, quantity="0.1", status="complete"):
    # Captured visible levels are outside the improved hypothetical quotes.
    bids = tuple(BookLevel(D(str(mid - i)), D("0.1")) for i in (1, 2, 3))
    asks = tuple(BookLevel(D(str(mid + i)), D("0.1")) for i in (1, 2, 3))
    trades = ()
    if side is not None:
        trades = (
            ExternalTrade(
                f"ex-{index}",
                T0 + timedelta(seconds=index * 5 - 1),
                side,
                D("99") if side is Side.SELL else D("102"),
                D(quantity),
            ),
        )
    buys = [t for t in trades if t.taker_side is Side.BUY]
    sells = [t for t in trades if t.taker_side is Side.SELL]
    return MarketTick(
        T0 + timedelta(seconds=index * 5),
        "BTC/USDT",
        bids[0].price,
        asks[0].price,
        external_buy_base=sum((t.quantity for t in buys), D("0")),
        external_sell_base=sum((t.quantity for t in sells), D("0")),
        external_buy_high=max((t.price for t in buys), default=None),
        external_sell_low=min((t.price for t in sells), default=None),
        book_bids=bids,
        book_asks=asks,
        external_trades=trades,
        trade_feed_status=status,
    )


def sample_ticks():
    return [
        market(0),
        market(1, side=Side.SELL),
        market(2, side=Side.BUY),
        market(3, mid=101),
    ]


def write_ticks(path: Path, ticks):
    path.write_text(
        "".join(json.dumps(record_json(asdict(t))) + "\n" for t in ticks),
        encoding="utf-8",
    )


class AccountingTests(unittest.TestCase):
    def run_engine(self, cost_basis=None, maker_fee=D("2")):
        e = MakerEngine(
            fixture_config(cost_basis=cost_basis, maker_fee=maker_fee),
            require_verified_flow=True,
            queue_model=True,
        )
        for tick in sample_ticks():
            e.on_tick(tick)
        e.close()
        self.assertIsNone(e.halt_reason)
        return e

    def test_two_hypothetical_fills_and_exact_ledger_reconciliation(self):
        e = self.run_engine()
        r = e.report()
        self.assertEqual(r["paper_fills_count"], 2)
        self.assertEqual(D(r["pnl_reconciliation_error_quote"]), D("0"))
        self.assertEqual(
            D(r["fee_paid_quote"]), sum((f.fee_quote for f in e.broker.fills), D("0"))
        )
        self.assertEqual(D(r["pnl_opening_inventory_mark_quote"]), D("0.05"))
        self.assertEqual(
            D(r["pnl_excess_vs_hold_quote"]),
            (
                D(r["pnl_paper_fills_at_end_mark_before_fees_quote"])
                - D(r["fee_paid_quote"])
            ),
        )
        self.assertEqual(
            D(r["mark_to_market_pnl_quote"]), D(r["pnl_total_reconciled_quote"])
        )
        self.assertEqual(len(e.performance.equity_curve), 4)
        self.assertEqual(r["arrival_mid_covered_fills"], 2)
        self.assertEqual(r["arrival_mid_missing_fills"], 0)

    def test_arrival_mid_shortfall_is_signed_and_not_claimed_as_actual_slippage(self):
        e = self.run_engine()
        r = e.report()
        expected = sum(
            (
                (D("1") if f.side is Side.BUY else D("-1"))
                * f.quantity
                * (f.price - f.arrival_mid)
                for f in e.broker.fills
            ),
            D("0"),
        )
        self.assertEqual(D(r["arrival_mid_shortfall_quote"]), expected)
        self.assertIn("price drift", r["arrival_mid_method"])

    def test_unknown_opening_cost_basis_is_not_invented(self):
        r = self.run_engine().report()
        self.assertEqual(r["cost_basis_status"], "unknown_opening_inventory_cost")
        self.assertIsNone(r["realized_pnl_cost_basis_quote"])
        self.assertIsNone(r["unrealized_pnl_cost_basis_quote"])

    def test_provided_cost_basis_enables_realized_unrealized(self):
        r = self.run_engine(cost_basis=D("98")).report()
        self.assertEqual(r["cost_basis_status"], "provided")
        self.assertIsNotNone(r["realized_pnl_cost_basis_quote"])
        self.assertIsNotNone(r["unrealized_pnl_cost_basis_quote"])

    def test_basis_changes_do_not_change_cashflow_total_pnl(self):
        unknown = self.run_engine().report()
        known = self.run_engine(cost_basis=D("50")).report()
        self.assertEqual(
            unknown["mark_to_market_pnl_quote"], known["mark_to_market_pnl_quote"]
        )

    def test_fee_scenario_reprices_fee_exactly(self):
        no_fee = self.run_engine(maker_fee=D("0")).report()
        fee = self.run_engine(maker_fee=D("5")).report()
        self.assertEqual(no_fee["paper_fills_count"], fee["paper_fills_count"])
        self.assertEqual(D(no_fee["fee_paid_quote"]), D("0"))
        self.assertGreater(D(fee["fee_paid_quote"]), D("0"))
        self.assertGreater(
            D(no_fee["mark_to_market_pnl_quote"]), D(fee["mark_to_market_pnl_quote"])
        )

    def test_drawdown_halt_reports_last_accepted_tick_consistently(self):
        config = replace(fixture_config(), max_drawdown_quote=D("0.01"))
        e = MakerEngine(config, require_verified_flow=True, queue_model=True)
        e.on_tick(market(0))
        e.on_tick(market(1, mid=99))
        self.assertEqual(e.halt_reason, "max_drawdown")
        r = e.report()
        self.assertEqual(
            D(r["mark_to_market_pnl_quote"]), D(r["pnl_total_reconciled_quote"])
        )
        self.assertEqual(D(r["pnl_reconciliation_error_quote"]), 0)

    def test_zero_fills_do_not_invent_shortfall(self):
        e = MakerEngine(fixture_config(), require_verified_flow=True, queue_model=True)
        e.on_tick(market(0))
        r = e.report()
        self.assertIsNone(r["arrival_mid_shortfall_quote"])
        self.assertEqual(r["paper_turnover_quote"], "0")

    def test_initial_cost_basis_validation(self):
        with self.assertRaises(ValueError):
            fixture_config(cost_basis=D("NaN"))
        with self.assertRaises(ValueError):
            fixture_config(cost_basis=D("-5"))
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            path.write_text('{"initial_base_cost_per_unit":"98.25"}')
            self.assertEqual(
                Config.from_file(path).initial_base_cost_per_unit, D("98.25")
            )
            path.write_text('{"initial_base_cost_per_unit":null}')
            self.assertIsNone(Config.from_file(path).initial_base_cost_per_unit)

    def test_dashboard_includes_bounded_equity_curve(self):
        e = self.run_engine()
        s = state_for_tick(e, sample_ticks()[-1], [], source_label="REPLAY")
        import liquidity_mm

        self.assertEqual(s["version"], liquidity_mm.__version__)
        self.assertEqual(len(s["equity_history"]), 4)
        self.assertIn("hold_equity_quote", s["equity_history"][0])


class BacktestTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / "ticks.jsonl"
        write_ticks(self.path, sample_ticks())
        self.out = self.root / "backtest-output"

    def test_full_replay_fee_grid_exports_and_determinism(self):
        c = fixture_config()
        result = run_backtest(c, filename=self.path, out=self.out, fee_grid="0,5")
        self.assertEqual(len(result["scenarios"]), 3)
        self.assertEqual(len(result["adverse_execution_cost_stress"]), 4)
        assumed = result["adverse_execution_cost_stress"][2]
        self.assertEqual(assumed["additional_adverse_cost_bps"], "5")
        self.assertEqual(
            D(assumed["additional_assumed_cost_quote"]),
            D(result["baseline"]["paper_turnover_quote"]) * D("5") / D("10000"),
        )
        self.assertEqual(
            D(assumed["pnl_after_assumed_cost_quote"]),
            D(result["baseline"]["mark_to_market_pnl_quote"])
            - D(assumed["additional_assumed_cost_quote"]),
        )
        self.assertEqual(result["baseline"]["paper_fills_count"], 2)
        self.assertEqual(D(result["baseline"]["pnl_reconciliation_error_quote"]), 0)
        self.assertEqual(
            result["manifest"]["input_file_sha256"],
            hashlib.sha256(self.path.read_bytes()).hexdigest(),
        )
        self.assertTrue((self.out / "dashboard_state.json").exists())
        self.assertTrue((self.out / "scenarios.json").exists())
        self.assertTrue((self.out / "backtest_manifest.json").exists())
        with (self.out / "equity_curve.csv").open(newline="") as handle:
            rows = list(csv.DictReader(handle))
        self.assertEqual(len(rows), 4)
        self.assertEqual(
            rows[-1]["total_pnl_quote"], result["baseline"]["mark_to_market_pnl_quote"]
        )
        with (self.out / "paper_fills.csv").open(newline="") as handle:
            fills = list(csv.DictReader(handle))
        self.assertEqual(len(fills), 2)
        self.assertTrue(all(f["arrival_mid"] for f in fills))
        self.assertEqual(self.path.read_bytes().count(b"\n"), 4)
        other = run_backtest(
            c, filename=self.path, out=self.root / "second", fee_grid="0,5"
        )
        self.assertEqual(result["baseline"], other["baseline"])
        self.assertEqual(result["scenarios"], other["scenarios"])

    def test_missing_trade_details_rejected_with_no_output(self):
        ticks = sample_ticks()
        ticks[0] = replace(ticks[0], external_trades=None)
        write_ticks(self.path, ticks)
        with self.assertRaisesRegex(ValueError, "individual public trades"):
            run_backtest(fixture_config(), filename=self.path, out=self.out)
        self.assertFalse(self.out.exists())

    def test_missing_depth_rejected(self):
        ticks = sample_ticks()
        ticks[1] = replace(ticks[1], book_bids=None, book_asks=None)
        write_ticks(self.path, ticks)
        with self.assertRaisesRegex(ValueError, "lacks depth"):
            run_backtest(fixture_config(), filename=self.path, out=self.out)

    def test_partial_trade_feed_rejected(self):
        ticks = sample_ticks()
        ticks[2] = replace(ticks[2], trade_feed_status="page_limit")
        write_ticks(self.path, ticks)
        with self.assertRaisesRegex(ValueError, "incomplete verified trade flow"):
            run_backtest(fixture_config(), filename=self.path, out=self.out)

    def test_halt_is_rejected_not_mislabeled_as_full_backtest(self):
        ticks = sample_ticks()
        ticks[2] = replace(
            ticks[2], timestamp=ticks[2].timestamp + timedelta(minutes=10)
        )
        write_ticks(self.path, ticks)
        with self.assertRaisesRegex(ValueError, "Backtest halted"):
            run_backtest(fixture_config(), filename=self.path, out=self.out)

    def test_refuses_nonempty_output_or_input_parent(self):
        with self.assertRaisesRegex(ValueError, "input directory"):
            run_backtest(fixture_config(), filename=self.path, out=self.root)
        self.out.mkdir()
        (self.out / "old.txt").write_text("keep")
        with self.assertRaisesRegex(ValueError, "must be empty"):
            run_backtest(fixture_config(), filename=self.path, out=self.out)
        self.assertEqual((self.out / "old.txt").read_text(), "keep")

    def test_cli_backtest(self):
        self.assertEqual(
            main(["backtest", "--file", str(self.path), "--out", str(self.out)]), 0
        )
        self.assertTrue((self.out / "report.json").is_file())

    def test_rejects_invalid_fee_scenarios(self):
        for value in (
            "",
            "-1",
            "NaN",
            "Infinity",
            "1001",
            "foo",
            "1,",
            "0,1,2,3,4,5,6,7,8",
        ):
            with self.subTest(value=value), self.assertRaises(ValueError):
                parse_fee_grid(value, D("2"))
        self.assertEqual(parse_fee_grid("2,0,0,5", D("2")), (D("2"), D("0"), D("5")))

    def test_scenario_http_endpoint_is_read_only(self):
        run_backtest(fixture_config(), filename=self.path, out=self.out, fee_grid="0,5")
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.out))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base = f"http://127.0.0.1:{server.server_port}"
            with urlopen(base + "/api/scenarios", timeout=2) as response:
                self.assertEqual(response.status, 200)
                self.assertEqual(response.headers["Cache-Control"], "no-store")
                data = json.load(response)
                self.assertEqual(len(data["scenarios"]), 3)
                self.assertEqual(len(data["adverse_execution_cost_stress"]), 4)
            with urlopen(base + "/", timeout=2) as response:
                html = response.read().decode("utf-8")
                self.assertIn('id="equity-svg"', html)
                self.assertIn('id="stress"', html)
                self.assertIn("PAPER ONLY", html)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_adverse_cost_grid_rejects_invalid_inputs(self):
        for value in (
            "",
            "-0.1",
            "201",
            "NaN",
            "Infinity",
            "x",
            "1,",
            "0,1,2,3,4,5,6,7,8",
        ):
            with self.subTest(value=value), self.assertRaises(ValueError):
                parse_adverse_cost_grid(value)
        self.assertEqual(parse_adverse_cost_grid("0,5,5,10"), (D("0"), D("5"), D("10")))

    def test_captured_run_with_transport_error_is_rejected(self):
        capture = self.root / "capture"
        capture.mkdir()
        ticks = capture / "market_ticks.jsonl"
        write_ticks(ticks, sample_ticks())
        (capture / "events.jsonl").write_text(
            '{"timestamp":"2026-12-01T00:00:00+00:00","event":"data_error"}\n'
        )
        (capture / "report.json").write_text('{"mode":"PAPER_ONLY","halt_reason":null}')
        with self.assertRaisesRegex(ValueError, "transport errors"):
            run_backtest(fixture_config(), filename=ticks, out=self.out)
        self.assertFalse(self.out.exists())

    def test_unfinalized_captured_run_is_rejected(self):
        capture = self.root / "capture"
        capture.mkdir()
        ticks = capture / "market_ticks.jsonl"
        write_ticks(ticks, sample_ticks())
        with self.assertRaisesRegex(ValueError, "finalized"):
            run_backtest(fixture_config(), filename=ticks, out=self.out)

    def test_captured_run_audit_is_explicitly_marked(self):
        capture = self.root / "capture"
        capture.mkdir()
        ticks = capture / "market_ticks.jsonl"
        write_ticks(ticks, sample_ticks())
        (capture / "events.jsonl").write_text('{"event":"shutdown"}\n')
        (capture / "report.json").write_text('{"mode":"PAPER_ONLY","halt_reason":null}')
        result = run_backtest(fixture_config(), filename=ticks, out=self.out)
        self.assertTrue(result["manifest"]["captured_run_audit_checked"])

    def test_bootstrap_first_tick_allowed(self):
        ticks = sample_ticks()
        ticks[0] = replace(
            ticks[0], trade_feed_status="bootstrap", external_flow_available=False
        )
        write_ticks(self.path, ticks)
        result = run_backtest(fixture_config(), filename=self.path, out=self.out)
        self.assertEqual(result["baseline"]["ticks"], 4)


if __name__ == "__main__":
    unittest.main()
