"""Book-aware quoting invariants and same-tape comparison regression tests."""

from __future__ import annotations

from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import unittest

from liquidity_mm.book_aware import visible_queue_at
from liquidity_mm.book_compare import run_book_comparison
from liquidity_mm.broker import PaperBroker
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
from liquidity_mm.strategy import InventoryMaker

START = datetime(2026, 12, 2, tzinfo=timezone.utc)


def settings(**overrides: object) -> Config:
    base = Config(
        initial_base=D("0.05"),
        target_base=D("0.05"),
        max_base=D("0.5"),
        initial_quote=D("1000"),
        base_order_amount=D("0.01"),
        max_order_notional=D("100"),
        min_order_notional=D("0.5"),
        maker_fee_bps=D("2"),
        max_fill_participation=D("1"),
        half_spread_bps=D("100"),
        max_market_spread_bps=D("300"),
        quote_refresh_bps=D("10000"),
        min_quote_lifetime_seconds=0,
        book_aware_enabled=True,
    )
    return replace(base, **overrides)


def market(index: int = 0, *, depth: bool = True, trade: bool = False) -> MarketTick:
    events = (
        ()
        if not trade
        else (
            ExternalTrade(
                "observed-1",
                START + timedelta(seconds=index * 5 - 1),
                Side.SELL,
                D("99.01"),
                D("0.1"),
            ),
        )
    )
    return MarketTick(
        timestamp=START + timedelta(seconds=index * 5),
        symbol="BTC/USDT",
        best_bid=D("99"),
        best_ask=D("101"),
        book_bids=(
            tuple(BookLevel(D("99") - D(i), D("2")) for i in range(3))
            if depth
            else None
        ),
        book_asks=(
            tuple(BookLevel(D("101") + D(i), D("2")) for i in range(3))
            if depth
            else None
        ),
        external_trades=events,
        trade_feed_status="complete",
        external_buy_base=D("0"),
        external_sell_base=D("0.1") if trade else D("0"),
        external_sell_low=D("99.01") if trade else None,
    )


class BookPricingTests(unittest.TestCase):
    def test_strategy_never_crosses_book_or_lowers_economic_floor(self) -> None:
        c = settings()
        tick = market()
        baseline = InventoryMaker(replace(c, book_aware_enabled=False)).generate(
            tick, c.initial_base
        )
        strategy = InventoryMaker(c)
        improved = strategy.generate(tick, c.initial_base)
        self.assertEqual(len(improved), 2)
        self.assertGreater(improved[0].price, baseline[0].price)
        self.assertLess(improved[1].price, baseline[1].price)
        self.assertLess(improved[0].price, tick.best_ask)
        self.assertGreater(improved[1].price, tick.best_bid)
        self.assertLessEqual(
            improved[0].price - baseline[0].price,
            tick.mid * c.book_max_improvement_bps / D("10000"),
        )
        self.assertLessEqual(
            baseline[1].price - improved[1].price,
            tick.mid * c.book_max_improvement_bps / D("10000"),
        )
        self.assertGreaterEqual(
            (tick.mid - improved[0].price) / tick.mid * D("10000"), c.book_min_edge_bps
        )
        self.assertGreaterEqual(
            (improved[1].price - tick.mid) / tick.mid * D("10000"), c.book_min_edge_bps
        )
        self.assertEqual(strategy.book_aware_improvements, 2)
        self.assertEqual(strategy.last_book_choices[Side.BUY].estimated_ahead_base, 0)
        self.assertEqual(strategy.last_book_choices[Side.SELL].estimated_ahead_base, 0)

    def test_absent_or_out_of_depth_never_invents_a_queue(self) -> None:
        c = settings()
        baseline = InventoryMaker(replace(c, book_aware_enabled=False)).generate(
            market(depth=False), c.initial_base
        )
        self.assertEqual(
            InventoryMaker(c).generate(market(depth=False), c.initial_base), baseline
        )
        estimate = visible_queue_at(market(), Side.BUY, D("95"))
        self.assertEqual(estimate.status, "outside_observed_depth")
        self.assertIsNone(estimate.ahead)
        self.assertEqual(
            visible_queue_at(market(depth=False), Side.BUY, D("99")).status,
            "missing_depth",
        )

    def test_estimator_matches_broker_placement(self) -> None:
        c = settings()
        tick = market()
        broker = PaperBroker(c, queue_model=True)
        for quote in InventoryMaker(c).generate(tick, c.initial_base):
            order = broker.place(quote, tick)
            self.assertIsNotNone(order)
            assert order is not None
            self.assertEqual(
                order.queue_ahead_base,
                visible_queue_at(tick, order.side, order.price).ahead,
            )

    def test_fee_floor_dominates_unreasonably_low_configured_min_edge(self) -> None:
        c = settings(book_min_edge_bps=D("1"), maker_fee_bps=D("5"))
        tick = market()
        quotes = InventoryMaker(c).generate(tick, c.initial_base)
        for quote in quotes:
            edge = (
                (
                    (tick.mid - quote.price)
                    if quote.side is Side.BUY
                    else (quote.price - tick.mid)
                )
                / tick.mid
                * D("10000")
            )
            self.assertGreaterEqual(edge, D("5"))

    def test_no_penalty_or_no_improvement_preserves_legacy_quotes(self) -> None:
        c = settings(book_max_improvement_bps=D("0"))
        tick = market()
        ordinary = InventoryMaker(replace(c, book_aware_enabled=False)).generate(
            tick, c.initial_base
        )
        self.assertEqual(InventoryMaker(c).generate(tick, c.initial_base), ordinary)

    def test_inventory_reservation_still_moves_quotes(self) -> None:
        c = settings(inventory_skew_bps=D("80"))
        tick = market()
        neutral = InventoryMaker(c).generate(tick, D("0.05"))
        long = InventoryMaker(c).generate(tick, D("0.4"))
        self.assertEqual(len(neutral), 2)
        self.assertEqual(len(long), 2)
        self.assertLess(long[0].price, neutral[0].price)
        self.assertLess(long[1].price, neutral[1].price)


class BookValidationTests(unittest.TestCase):
    def test_engine_requires_verified_queue_mode(self) -> None:
        with self.assertRaisesRegex(ValueError, "requires verified"):
            MakerEngine(settings(), require_verified_flow=False, queue_model=False)
        with self.assertRaisesRegex(ValueError, "requires verified"):
            MakerEngine(settings(), require_verified_flow=True, queue_model=False)
        MakerEngine(settings(), require_verified_flow=True, queue_model=True)

    def test_config_requires_real_boolean_and_finite_bps(self) -> None:
        with self.assertRaisesRegex(ValueError, "boolean"):
            replace(settings(), book_aware_enabled="true")
        with self.assertRaisesRegex(ValueError, "positive queue penalty"):
            replace(settings(), book_queue_penalty_cap_bps=D("0"))
        with self.assertRaisesRegex(ValueError, "finite decimal"):
            replace(settings(), book_min_edge_bps=D("NaN"))
        with self.assertRaisesRegex(ValueError, "safety bound"):
            replace(settings(), book_max_improvement_bps=D("101"))
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            path.write_text('{"book_aware_enabled": "true"}', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "boolean"):
                Config.from_file(path)
            path.write_text('{"book_aware_enabled": true}', encoding="utf-8")
            self.assertTrue(Config.from_file(path).book_aware_enabled)

    def test_legacy_strategy_preserves_original_quotes(self) -> None:
        c = settings(book_aware_enabled=False)
        tick = market(depth=False)
        q = InventoryMaker(c).generate(tick, c.initial_base)
        self.assertEqual(
            [(i.side, i.price) for i in q], [(Side.BUY, D("99")), (Side.SELL, D("101"))]
        )

    def test_too_little_observed_depth_keeps_baseline_quotes(self) -> None:
        c = settings(half_spread_bps=D("200"))
        engine = MakerEngine(c, require_verified_flow=True, queue_model=True)
        engine.on_tick(market())
        placed = {o.side: o.price for o in engine.broker.orders.values()}
        self.assertEqual(len(placed), 2)
        # The second tick has valid best-price depth, but no observed
        # liquidity at the quote prices. Book-aware pricing cannot evaluate
        # any candidate, so the baseline quotes stand with an unknown queue.
        shallow = replace(
            market(1),
            book_bids=(BookLevel(D("99"), D("2")),),
            book_asks=(BookLevel(D("101"), D("2")),),
        )
        engine.on_tick(shallow)
        self.assertEqual(
            {o.side: o.price for o in engine.broker.orders.values()}, placed
        )
        self.assertEqual(engine.cancel_reasons["book_aware_no_safe_quote"], 0)
        self.assertGreaterEqual(engine.strategy.book_aware_skipped_sides, 2)

    def test_no_strategy_quote_cancels_stale_quotes(self) -> None:
        from unittest.mock import patch

        engine = MakerEngine(settings(), require_verified_flow=True, queue_model=True)
        engine.on_tick(market())
        self.assertEqual(len(engine.broker.orders), 2)
        with patch.object(engine.strategy, "generate", return_value=()):
            engine.on_tick(market(1))
        self.assertEqual(len(engine.broker.orders), 0)
        self.assertEqual(engine.cancel_reasons["book_aware_no_safe_quote"], 2)

    def test_missing_book_halts_quotes_in_queue_mode(self) -> None:
        engine = MakerEngine(settings(), require_verified_flow=True, queue_model=True)
        engine.on_tick(market())
        self.assertEqual(len(engine.broker.orders), 2)
        engine.on_tick(market(1, depth=False))
        self.assertEqual(len(engine.broker.orders), 0)
        self.assertEqual(engine.cancel_reasons["book_depth_unavailable"], 2)


class BookCompareTests(unittest.TestCase):
    def test_same_tape_comparison_persists_both_scenarios_and_is_deterministic(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            file = root / "sample.jsonl"
            data = [market(), market(1, trade=True), market(2)]
            file.write_text(
                "".join(json.dumps(record_json(asdict(t))) + "\n" for t in data),
                encoding="utf-8",
            )
            first = run_book_comparison(settings(), filename=file, out=root / "first")
            again = run_book_comparison(settings(), filename=file, out=root / "again")
            self.assertEqual(first, again)
            baseline, aware = first["scenarios"]
            self.assertEqual(baseline["strategy"], "baseline_inventory")
            self.assertEqual(aware["strategy"], "book_aware")
            self.assertEqual(baseline["ticks"], aware["ticks"])
            self.assertEqual(
                baseline["public_trade_events"], aware["public_trade_events"]
            )
            self.assertEqual(baseline["paper_fills"], 0)
            self.assertEqual(aware["paper_fills"], 1)
            self.assertEqual(aware["queue_not_consumed"], 0)
            self.assertEqual(aware["book_improved_quotes"], 6)
            self.assertEqual(D(aware["pnl_reconciliation_error_quote"]), D("0"))
            self.assertEqual(
                (root / "first/book_comparison.csv").read_bytes(),
                (root / "again/book_comparison.csv").read_bytes(),
            )

    def test_refuses_overwrite_and_unfinalized_captured_log(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            captured = root / "capture"
            captured.mkdir()
            source = captured / "market_ticks.jsonl"
            source.write_text(json.dumps(record_json(asdict(market()))) + "\n")
            with self.assertRaisesRegex(ValueError, "finalized"):
                run_book_comparison(settings(), filename=source, out=root / "result")
            independent = root / "sample.jsonl"
            independent.write_bytes(source.read_bytes())
            with self.assertRaisesRegex(ValueError, "ancestors"):
                run_book_comparison(settings(), filename=independent, out=root)
            result = run_book_comparison(
                settings(), filename=independent, out=root / "result"
            )
            self.assertEqual(result["strategy_count"], 2)
            with self.assertRaisesRegex(ValueError, "new or empty"):
                run_book_comparison(
                    settings(), filename=independent, out=root / "result"
                )


if __name__ == "__main__":
    unittest.main()
