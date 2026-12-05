"""Offline, deterministic checks of risk controls and simulated matching."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest

from liquidity_mm.broker import PaperBroker
from liquidity_mm.cli import main
from liquidity_mm.config import Config
from liquidity_mm.engine import MakerEngine
from liquidity_mm.feed import (
    CcxtPublicFeed,
    replay_file,
    synthetic_feed,
    tick_from_record,
)
from liquidity_mm.model import D, MarketTick, Quote, Side, ceil_step, dec, floor_step
from liquidity_mm.strategy import InventoryMaker


T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


def tick(second: int = 0, *, bid: str = "99", ask: str = "101", **kwargs) -> MarketTick:
    return MarketTick(
        T0 + timedelta(seconds=second), "BTC/USDT", D(bid), D(ask), **kwargs
    )


def c(**changes) -> Config:
    return replace(
        Config(
            price_tick=D("0.01"),
            amount_step=D("0.001"),
            min_order_notional=D("1"),
            initial_base=D("1"),
            initial_quote=D("1000"),
            target_base=D("1"),
            max_base=D("2"),
            base_order_amount=D("0.1"),
            half_spread_bps=D("10"),
            maker_fee_bps=D("2"),
            quote_refresh_bps=D("1"),
            max_market_spread_bps=D("300"),
        ),
        **changes,
    )


class DomainTests(unittest.TestCase):
    def test_decimal_rejects_float(self):
        with self.assertRaises(ValueError):
            dec(0.1)

    def test_decimal_rejects_nonfinite(self):
        with self.assertRaises(ValueError):
            dec("NaN")

    def test_tick_rounding(self):
        self.assertEqual(floor_step(D("1.039"), D("0.01")), D("1.03"))
        self.assertEqual(ceil_step(D("1.031"), D("0.01")), D("1.04"))

    def test_timestamp_timezone_required(self):
        with self.assertRaises(ValueError):
            MarketTick(datetime(2026, 1, 1), "BTC/USDT", D("99"), D("101"))

    def test_crossed_market_rejected(self):
        with self.assertRaises(ValueError):
            tick(bid="101", ask="101")

    def test_positive_external_flow_requires_bound(self):
        with self.assertRaises(ValueError):
            tick(external_buy_base=D("1"))

    def test_negative_external_flow_rejected(self):
        with self.assertRaises(ValueError):
            tick(external_sell_base=D("-1"))

    def test_config_invalid_position(self):
        with self.assertRaises(ValueError):
            c(max_base=D("0.01"))

    def test_config_disallows_unbounded_participation(self):
        with self.assertRaises(ValueError):
            c(max_fill_participation=D("1.1"))

    def test_config_strict_file(self):
        with tempfile.TemporaryDirectory() as root:
            file = Path(root) / "config.json"
            file.write_text('{"bogus":"42"}')
            with self.assertRaises(ValueError):
                Config.from_file(file)
            file.write_text('{"initial_quote":50.5}')
            with self.assertRaises(ValueError):
                Config.from_file(file)

    def test_read_tick(self):
        got = tick_from_record(
            {
                "timestamp": "2026-01-01T00:00:00Z",
                "symbol": "BTC/USDT",
                "best_bid": "99",
                "best_ask": "101",
            }
        )
        self.assertEqual(got.mid, D("100"))

    def test_replay_invalid_line_reported(self):
        with tempfile.TemporaryDirectory() as root:
            p = Path(root) / "bad.jsonl"
            p.write_text('{"timestamp":"wrong"}\n')
            with self.assertRaisesRegex(ValueError, "line 1"):
                list(replay_file(p))


class StrategyTests(unittest.TestCase):
    def test_post_only_quotes_and_tick_rounding(self):
        strategy = InventoryMaker(c())
        quotes = strategy.generate(tick(), D("1"))
        self.assertEqual(len(quotes), 2)
        self.assertLess(quotes[0].price, D("101"))
        self.assertGreater(quotes[1].price, D("99"))
        self.assertEqual(quotes[0].price % D("0.01"), 0)
        self.assertEqual(quotes[1].price % D("0.01"), 0)

    def test_inventory_skew_reduces_prices_when_long(self):
        strategy = InventoryMaker(c())
        neutral = strategy.generate(tick(), D("1"))
        long = strategy.generate(tick(), D("1.5"))
        self.assertLess(long[0].price, neutral[0].price)
        self.assertLess(long[1].price, neutral[1].price)

    def test_volatility_widens_quotes(self):
        strategy = InventoryMaker(c(volatility_spread_factor=D("1")))
        strategy.update_market(tick())
        initial = strategy.generate(tick(), D("1"))
        strategy.update_market(tick(3, bid="105", ask="107"))
        widened = strategy.generate(tick(3, bid="105", ask="107"), D("1"))
        self.assertGreater(
            widened[1].price - widened[0].price, initial[1].price - initial[0].price
        )


class BrokerTests(unittest.TestCase):
    def test_no_self_crossing(self):
        broker = PaperBroker(c())
        snap = tick()
        self.assertIsNotNone(broker.place(Quote(Side.SELL, D("100"), D("0.1")), snap))
        self.assertIsNone(broker.place(Quote(Side.BUY, D("100"), D("0.1")), snap))
        self.assertEqual(broker.placements, 1)

    def test_post_only_protection(self):
        broker = PaperBroker(c())
        self.assertIsNone(broker.place(Quote(Side.BUY, D("101"), D("0.1")), tick()))
        self.assertIsNone(broker.place(Quote(Side.SELL, D("99"), D("0.1")), tick()))

    def test_no_paper_fill_from_own_orders(self):
        broker = PaperBroker(c())
        broker.place(Quote(Side.BUY, D("99"), D("0.1")), tick())
        broker.place(Quote(Side.SELL, D("101"), D("0.1")), tick())
        self.assertEqual(broker.process_external_flow(tick(3)), [])
        self.assertEqual(len(broker.orders), 2)

    def test_external_trade_bound_and_volume_required(self):
        broker = PaperBroker(c(max_fill_participation=D("0.25")))
        broker.place(Quote(Side.BUY, D("99"), D("0.1")), tick())
        no_fill = tick(3, external_sell_base=D("1"), external_sell_low=D("99.01"))
        self.assertEqual(broker.process_external_flow(no_fill), [])
        fill = tick(6, external_sell_base=D("0.08"), external_sell_low=D("98"))
        fills = broker.process_external_flow(fill)
        self.assertEqual(len(fills), 1)
        self.assertEqual(fills[0].quantity, D("0.02"))
        self.assertEqual(fills[0].side, Side.BUY)

    def test_fee_accounting_on_buy_and_sell(self):
        broker = PaperBroker(c())
        buy = broker.place(Quote(Side.BUY, D("99"), D("0.1")), tick())
        self.assertIsNotNone(buy)
        fills = broker.process_external_flow(
            tick(3, external_sell_base=D("1"), external_sell_low=D("98"))
        )
        self.assertEqual(fills[0].fee_quote, D("0.00198"))
        self.assertEqual(broker.base_balance, D("1.1"))
        self.assertEqual(broker.quote_balance, D("990.09802"))
        sell = broker.place(Quote(Side.SELL, D("101"), D("0.1")), tick(6))
        self.assertIsNotNone(sell)
        broker.process_external_flow(
            tick(9, external_buy_base=D("1"), external_buy_high=D("102"))
        )
        self.assertEqual(broker.base_balance, D("1.0"))
        self.assertEqual(broker.quote_balance, D("1000.19600"))

    def test_balance_reservation_limits_double_spend(self):
        broker = PaperBroker(c(initial_quote=D("10"), max_quote_usage_fraction=D("1")))
        first = broker.place(Quote(Side.BUY, D("99"), D("1")), tick())
        self.assertIsNotNone(first)
        self.assertEqual(first.remaining, D("0.100"))
        self.assertEqual(broker.available_quote(), D("0.0980200"))
        self.assertIsNone(broker.place(Quote(Side.BUY, D("99"), D("0.1")), tick()))

    def test_inventory_limit_prevents_additional_buys(self):
        broker = PaperBroker(c(initial_base=D("2"), target_base=D("1")))
        self.assertIsNone(broker.place(Quote(Side.BUY, D("99"), D("0.1")), tick()))

    def test_sell_reservation(self):
        broker = PaperBroker(c(initial_base=D("0.05")))
        order = broker.place(Quote(Side.SELL, D("101"), D("0.1")), tick())
        self.assertIsNotNone(order)
        self.assertEqual(order.remaining, D("0.05"))
        self.assertEqual(broker.available_base(), D("0"))

    def test_crossing_public_book_cancels(self):
        broker = PaperBroker(c())
        placed = broker.place(Quote(Side.BUY, D("99"), D("0.1")), tick())
        self.assertIsNotNone(placed)
        killed = broker.cancel_non_post_only(tick(3, bid="97", ask="98"))
        self.assertEqual(killed, [placed.order_id])
        self.assertEqual(
            broker.process_external_flow(
                tick(
                    3,
                    bid="97",
                    ask="98",
                    external_sell_base=D("1"),
                    external_sell_low=D("90"),
                )
            ),
            [],
        )


class EngineTests(unittest.TestCase):
    def test_demo_determinism(self):
        def run():
            engine = MakerEngine(Config())
            for item in synthetic_feed(engine.config.symbol, 25, 17):
                engine.on_tick(item)
            engine.close()
            return engine.report(), engine.events

        self.assertEqual(run(), run())

    def test_report_separates_external_from_paper(self):
        engine = MakerEngine(c(max_fill_participation=D("0.5")))
        engine.on_tick(tick())
        book = engine.broker.get(Side.BUY)
        self.assertIsNotNone(book)
        engine.on_tick(tick(3, external_sell_base=D("1"), external_sell_low=D("80")))
        report = engine.report()
        self.assertEqual(report["rolling_5m_external_base"], "1")
        self.assertEqual(report["exchange_reported_volume_includes_paper_fills"], False)
        self.assertGreater(int(report["paper_fills_count"]), 0)

    def test_market_data_gap_halts_and_cancels(self):
        engine = MakerEngine(c(max_gap_seconds=5))
        engine.on_tick(tick())
        self.assertGreater(len(engine.broker.orders), 0)
        engine.on_tick(tick(10))
        self.assertEqual(engine.halt_reason, "market_data_gap")
        self.assertFalse(engine.broker.orders)

    def test_non_monotonic_time_halts(self):
        engine = MakerEngine(c())
        engine.on_tick(tick())
        engine.on_tick(tick())
        self.assertEqual(engine.halt_reason, "non_monotonic_timestamp")

    def test_price_jump_halts(self):
        engine = MakerEngine(c(max_tick_change_bps=D("100")))
        engine.on_tick(tick())
        engine.on_tick(tick(3, bid="120", ask="122"))
        self.assertEqual(engine.halt_reason, "excessive_price_change")
        self.assertFalse(engine.broker.orders)

    def test_wide_spread_pauses(self):
        engine = MakerEngine(c(max_market_spread_bps=D("100")))
        engine.on_tick(tick(bid="99.8", ask="100.2"))
        self.assertTrue(engine.broker.orders)
        engine.on_tick(tick(3, bid="99", ask="101"))
        self.assertIsNone(engine.halt_reason)
        self.assertFalse(engine.broker.orders)

    def test_max_drawdown_halts(self):
        engine = MakerEngine(
            c(max_drawdown_quote=D("1"), max_tick_change_bps=D("1000"))
        )
        engine.on_tick(tick())
        engine.on_tick(tick(3, bid="94", ask="96"))
        self.assertEqual(engine.halt_reason, "max_drawdown")

    def test_repeated_errors_halts(self):
        engine = MakerEngine(c(max_consecutive_errors=2))
        engine.on_tick(tick())
        engine.on_data_error(T0 + timedelta(seconds=1), "timeout")
        self.assertIsNone(engine.halt_reason)
        engine.on_data_error(T0 + timedelta(seconds=2), "timeout")
        self.assertEqual(engine.halt_reason, "repeated_data_errors")
        self.assertFalse(engine.broker.orders)

    def test_min_lifetime_avoids_churn(self):
        engine = MakerEngine(c(min_quote_lifetime_seconds=10))
        engine.on_tick(tick())
        placements = engine.broker.placements
        engine.on_tick(tick(3, bid="99.2", ask="101.2"))
        self.assertEqual(engine.broker.placements, placements)

    def test_missing_volume_is_null_not_zero(self):
        engine = MakerEngine(c())
        engine.on_tick(replace(tick(), external_flow_available=False))
        report = engine.report()
        self.assertIsNone(report["rolling_5m_external_base"])
        self.assertEqual(report["rolling_5m_flow_data_coverage"], "unavailable")
        self.assertEqual(report["rolling_5m_flow_missing_ticks"], 1)
        self.assertEqual(report["paper_filled_base"], "0")

    def test_partially_missing_volume_disables_total(self):
        engine = MakerEngine(c())
        engine.on_tick(tick())
        engine.on_tick(replace(tick(3), external_flow_available=False))
        report = engine.report()
        self.assertIsNone(report["rolling_5m_external_base"])
        self.assertEqual(report["rolling_5m_flow_data_coverage"], "partial")

    def test_observed_drawdown_is_peak_to_trough_not_current(self):
        engine = MakerEngine(
            c(max_drawdown_quote=D("1000"), max_tick_change_bps=D("1500"))
        )
        engine.on_tick(tick())
        engine.on_tick(tick(3, bid="95", ask="97"))
        down = D(engine.report()["max_equity_drawdown_quote"])
        self.assertGreater(down, D("0"))
        engine.on_tick(tick(6, bid="105", ask="107"))
        self.assertEqual(D(engine.report()["max_equity_drawdown_quote"]), down)

    def test_no_lookahead_fill_on_first_tick(self):
        engine = MakerEngine(c())
        engine.on_tick(
            tick(
                external_buy_base=D("10"),
                external_buy_high=D("130"),
                external_sell_base=D("10"),
                external_sell_low=D("70"),
            )
        )
        self.assertEqual(len(engine.broker.fills), 0)

    def test_synthetic_invariants(self):
        config = Config()
        engine = MakerEngine(config)
        for item in synthetic_feed(config.symbol, 200, 123):
            engine.on_tick(item)
            self.assertGreaterEqual(engine.broker.base_balance, D("0"))
            self.assertLessEqual(engine.broker.base_balance, config.max_base)
            self.assertGreaterEqual(engine.broker.quote_balance, D("0"))
            self.assertGreaterEqual(engine.broker.available_quote(), D("0"))
            self.assertGreaterEqual(engine.broker.available_base(), D("0"))
            self.assertLessEqual(len(engine.broker.orders), 2)
            bid = engine.broker.get(Side.BUY)
            ask = engine.broker.get(Side.SELL)
            if bid and ask:
                self.assertLess(bid.price, ask.price)
            if bid:
                self.assertLess(bid.price, item.best_ask)
            if ask:
                self.assertGreater(ask.price, item.best_bid)
            if engine.halt_reason:
                break

    def test_no_market_trades_with_missing_data(self):
        with self.assertRaisesRegex(ValueError, "Missing external trade feed"):
            replace(
                tick(external_sell_base=D("1"), external_sell_low=D("98")),
                external_flow_available=False,
            )

    def test_parser_rejects_timezone_free_timestamp(self):
        with self.assertRaisesRegex(ValueError, "UTC offset"):
            tick_from_record(
                {
                    "timestamp": "2026-01-01T00:00:00",
                    "symbol": "BTC/USDT",
                    "best_bid": "99",
                    "best_ask": "101",
                }
            )

    def test_replay_cli_exports(self):
        with tempfile.TemporaryDirectory() as root:
            src = Path(root) / "ticks.jsonl"
            out = Path(root) / "out"
            from liquidity_mm.feed import synthetic_feed

            source = list(synthetic_feed("BTC/USDT", count=2))
            src.write_text(
                "\n".join(
                    json.dumps(
                        {
                            "timestamp": t.timestamp.isoformat(),
                            "symbol": t.symbol,
                            "best_bid": str(t.best_bid),
                            "best_ask": str(t.best_ask),
                            "external_buy_base": str(t.external_buy_base),
                            "external_sell_base": str(t.external_sell_base),
                            "external_buy_high": (
                                str(t.external_buy_high)
                                if t.external_buy_high is not None
                                else None
                            ),
                            "external_sell_low": (
                                str(t.external_sell_low)
                                if t.external_sell_low is not None
                                else None
                            ),
                        }
                    )
                    for t in source
                )
                + "\n"
            )
            with redirect_stdout(io.StringIO()):
                self.assertEqual(
                    main(["replay", "--file", str(src), "--out", str(out)]), 0
                )
            self.assertTrue((out / "report.json").exists())
            self.assertTrue((out / "events.jsonl").exists())
            self.assertTrue((out / "paper_fills.csv").exists())
            report = json.loads((out / "report.json").read_text())
            self.assertEqual(report["mode"], "PAPER_ONLY")


class PublicFeedTests(unittest.TestCase):
    def test_ticker_24h_volume_readonly(self):
        class FakeExchange:
            def __init__(self):
                self.calls = []

            def fetch_order_book(self, symbol, limit=5):
                self.calls.append("book")
                return {"bids": [[99.5, 1]], "asks": [[100.5, 1]]}

            def fetch_ticker(self, symbol):
                self.calls.append("ticker")
                return {"baseVolume": 125.75}

        feed = CcxtPublicFeed.__new__(CcxtPublicFeed)
        feed.symbol = "BTC/USDT"
        feed.exchange = FakeExchange()
        feed.with_24h_volume = True
        result = feed.poll()
        self.assertEqual(result.public_24h_base_volume, D("125.75"))
        self.assertFalse(result.external_flow_available)
        self.assertEqual(feed.exchange.calls, ["book", "ticker"])
        engine = MakerEngine(c())
        engine.on_tick(result)
        self.assertEqual(engine.report()["public_reported_24h_base_volume"], "125.75")
        self.assertIsNone(engine.report()["rolling_5m_external_base"])

    def test_book_only_never_fetches_ticker_or_orders(self):
        class FakeExchange:
            def __init__(self):
                self.calls = []

            def fetch_order_book(self, symbol, limit=5):
                self.calls.append("book")
                return {"bids": [[99.5, 1]], "asks": [[100.5, 1]]}

        feed = CcxtPublicFeed.__new__(CcxtPublicFeed)
        feed.symbol = "BTC/USDT"
        feed.exchange = FakeExchange()
        feed.with_24h_volume = False
        result = feed.poll()
        self.assertIsNone(result.public_24h_base_volume)
        self.assertFalse(result.external_flow_available)
        self.assertEqual(feed.exchange.calls, ["book"])


if __name__ == "__main__":
    unittest.main()
