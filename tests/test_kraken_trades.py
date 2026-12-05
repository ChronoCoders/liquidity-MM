"""Offline integration and failure-mode tests for native public Kraken trade flow."""

from __future__ import annotations

from dataclasses import replace
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
from datetime import datetime, timedelta, timezone
import unittest
from unittest.mock import patch

from liquidity_mm.broker import PaperBroker
from liquidity_mm.config import Config
from liquidity_mm.engine import MakerEngine
from liquidity_mm.cli import main
from liquidity_mm.volume import VolumeTracker
from liquidity_mm.feed import CcxtPublicFeed, KrakenTradeCollector, tick_from_record
from liquidity_mm.model import D, ExternalTrade, MarketTick, Quote, Side


NOW = datetime(2026, 12, 1, tzinfo=timezone.utc)


def trade(
    trade_id: int, second: int, side: str, price: str = "100", quantity: str = "0.25"
) -> list[object]:
    # Raw Kraken spot result: price, volume, timestamp, taker side, type, misc, ID.
    return [
        price,
        quantity,
        str(int(NOW.timestamp()) + second),
        side,
        "m",
        "",
        trade_id,
    ]


def market(
    second: int = 0,
    *,
    trades: tuple[ExternalTrade, ...] | None = None,
    available: bool = True,
) -> MarketTick:
    events = trades or ()
    buys = [t for t in events if t.taker_side is Side.BUY]
    sells = [t for t in events if t.taker_side is Side.SELL]
    return MarketTick(
        timestamp=NOW + timedelta(seconds=second),
        symbol="BTC/USDT",
        best_bid=D("99"),
        best_ask=D("101"),
        external_buy_base=sum((t.quantity for t in buys), D("0")),
        external_sell_base=sum((t.quantity for t in sells), D("0")),
        external_buy_high=max((t.price for t in buys), default=None),
        external_sell_low=min((t.price for t in sells), default=None),
        external_flow_available=available,
        external_trades=trades,
        trade_feed_status="complete" if available else "bootstrap",
    )


class MockExchange:
    def __init__(self, pages):
        self.pages = list(pages)
        self.params = []

    def public_get_trades(self, params):
        self.params.append(dict(params))
        if not self.pages:
            raise AssertionError("Unexpected extra trade page")
        page, cursor = self.pages.pop(0)
        return {"error": [], "result": {"XBTUSDT": page, "last": str(cursor)}}


class KrakenCollectorTests(unittest.TestCase):
    def test_bootstrap_ignores_history_then_observes_incremental_flow(self):
        ex = MockExchange(
            [
                ([trade(1, 0, "s")], "1000000000"),
                ([trade(1, 0, "s"), trade(2, 2, "b", "101", "0.2")], "2000000000"),
                ([], "2000000000"),
            ]
        )
        collector = KrakenTradeCollector(ex, "XBTUSDT")
        self.assertEqual(collector.poll(), ((), False, "bootstrap"))
        current, available, status = collector.poll()
        self.assertTrue(available)
        self.assertEqual(status, "complete")
        self.assertEqual([t.trade_id for t in current], ["2"])
        self.assertEqual(current[0].taker_side, Side.BUY)
        self.assertEqual(current[0].price, D("101"))
        self.assertEqual(collector.poll(), ((), True, "complete"))
        self.assertNotIn("since", ex.params[0])
        self.assertEqual(ex.params[1]["since"], "1000000000")
        self.assertEqual(ex.params[2]["since"], "2000000000")

    def test_native_cursor_not_rounded_to_milliseconds(self):
        initial = "1770000000123456789"
        ex = MockExchange([([trade(1, 0, "b")], initial), ([], initial)])
        coll = KrakenTradeCollector(ex, "XBTUSDT")
        coll.poll()
        coll.poll()
        self.assertEqual(ex.params[1]["since"], initial)

    def test_page_by_page_and_boundary_deduplication(self):
        ex = MockExchange(
            [
                ([trade(1, 0, "b")], "100"),
                ([trade(1, 0, "b"), trade(2, 1, "s")], "200"),
                ([trade(2, 1, "s"), trade(3, 2, "b")], "300"),
                ([trade(4, 3, "s")], "400"),
            ]
        )
        coll = KrakenTradeCollector(ex, "XBTUSDT", page_size=2, max_pages=3)
        coll.poll()
        rows, complete, status = coll.poll()
        self.assertTrue(complete)
        self.assertEqual(status, "complete")
        self.assertEqual([t.trade_id for t in rows], ["2", "3", "4"])
        self.assertEqual(coll.cursor, "400")
        self.assertEqual(coll.last_page_count, 3)

    def test_page_limit_marks_gap_and_rebootstraps(self):
        ex = MockExchange(
            [
                ([trade(1, 0, "b")], "100"),
                ([trade(2, 1, "s"), trade(3, 2, "b")], "200"),
                ([trade(4, 3, "s")], "400"),
            ]
        )
        coll = KrakenTradeCollector(ex, "XBTUSDT", page_size=2, max_pages=1)
        coll.poll()
        self.assertEqual(coll.poll(), ((), False, "page_limit"))
        self.assertIsNone(coll.cursor)
        self.assertEqual(coll.poll(), ((), False, "bootstrap"))
        self.assertNotIn("since", ex.params[-1])

    def test_full_page_nonadvancing_cursor_is_not_complete(self):
        ex = MockExchange(
            [
                ([trade(1, 0, "b")], "100"),
                ([trade(1, 0, "b"), trade(2, 1, "s")], "100"),
            ]
        )
        coll = KrakenTradeCollector(ex, "XBTUSDT", page_size=2, max_pages=3)
        coll.poll()
        self.assertEqual(coll.poll(), ((), False, "page_limit"))

    def test_unknown_taker_side_fails_closed(self):
        ex = MockExchange([([trade(1, 0, "b")], "100"), ([trade(2, 1, "x")], "200")])
        coll = KrakenTradeCollector(ex, "XBTUSDT")
        coll.poll()
        with self.assertRaisesRegex(ValueError, "taker side"):
            coll.poll()
        self.assertEqual(coll.cursor, "100")

    def test_missing_trade_id_fails_closed(self):
        bad = trade(1, 0, "b")[:6]
        ex = MockExchange([([bad], "100")])
        with self.assertRaisesRegex(ValueError, "unique execution ID"):
            KrakenTradeCollector(ex, "XBTUSDT").poll()

    def test_trade_id_conflict_fails_closed(self):
        ex = MockExchange(
            [([trade(1, 0, "b")], "100"), ([trade(1, 0, "b", "102")], "200")]
        )
        coll = KrakenTradeCollector(ex, "XBTUSDT")
        coll.poll()
        with self.assertRaisesRegex(ValueError, "Conflicting"):
            coll.poll()
        self.assertEqual(coll.cursor, "100")

    def test_regressed_cursor_fails_closed(self):
        ex = MockExchange([([trade(1, 0, "b")], "100"), ([trade(2, 1, "b")], "90")])
        coll = KrakenTradeCollector(ex, "XBTUSDT")
        coll.poll()
        with self.assertRaisesRegex(ValueError, "Regressed"):
            coll.poll()

    def test_rejects_nonmonotonic_batch(self):
        ex = MockExchange(
            [([trade(1, 0, "b")], "100"), ([trade(3, 3, "b"), trade(2, 2, "b")], "200")]
        )
        coll = KrakenTradeCollector(ex, "XBTUSDT")
        coll.poll()
        with self.assertRaisesRegex(ValueError, "Non-monotonic"):
            coll.poll()

    def test_rejects_malformed_response(self):
        class BadExchange:
            def public_get_trades(self, params):
                return {"error": ["EGeneral:Invalid arguments"], "result": {}}

        with self.assertRaisesRegex(ValueError, "reported an error"):
            KrakenTradeCollector(BadExchange(), "XBTUSDT").poll()

    def test_regressed_trade_timestamp_across_polls(self):
        ex = MockExchange(
            [
                ([trade(1, 3, "b")], "100"),
                ([trade(2, 2, "b")], "200"),
            ]
        )
        collector = KrakenTradeCollector(ex, "XBTUSDT")
        collector.poll()
        with self.assertRaisesRegex(ValueError, "regressed across polls"):
            collector.poll()
        self.assertEqual(collector.cursor, "100")

    def test_page_bounds(self):
        with self.assertRaises(ValueError):
            KrakenTradeCollector(MockExchange([]), "XBTUSDT", max_pages=0)
        with self.assertRaises(ValueError):
            KrakenTradeCollector(MockExchange([]), "XBTUSDT", page_size=1001)

    def test_adapter_summary_uses_validated_trade_events(self):
        ex = MockExchange(
            [
                ([trade(1, 0, "s")], "100"),
                (
                    [trade(2, 1, "b", "102", "0.3"), trade(3, 2, "s", "98", "0.4")],
                    "200",
                ),
            ]
        )

        class MockBook:
            def fetch_order_book(self, symbol, limit=5):
                return {"bids": [[99, 1]], "asks": [[101, 1]]}

            def public_get_trades(self, params):
                return ex.public_get_trades(params)

        feed = CcxtPublicFeed.__new__(CcxtPublicFeed)
        feed.symbol = "BTC/USDT"
        feed.exchange = MockBook()
        feed.with_24h_volume = False
        feed.trade_collector = KrakenTradeCollector(feed.exchange, "XBTUSDT")
        first = feed.poll()
        self.assertEqual(first.trade_feed_status, "bootstrap")
        self.assertFalse(first.external_flow_available)
        second = feed.poll()
        self.assertTrue(second.external_flow_available)
        self.assertEqual(second.external_buy_base, D("0.3"))
        self.assertEqual(second.external_buy_high, D("102"))
        self.assertEqual(second.external_sell_base, D("0.4"))
        self.assertEqual(second.external_sell_low, D("98"))
        self.assertEqual(len(second.external_trades), 2)


class TradeExecutionTests(unittest.TestCase):
    def test_trade_before_order_creation_never_fills(self):
        config = replace(
            Config(),
            initial_base=D("1"),
            max_base=D("2"),
            target_base=D("1"),
            initial_quote=D("1000"),
            amount_step=D("0.001"),
            min_order_notional=D("1"),
            base_order_amount=D("0.1"),
            max_fill_participation=D("0.5"),
        )
        broker = PaperBroker(config)
        placed = broker.place(Quote(Side.SELL, D("102"), D("0.1")), market())
        self.assertIsNotNone(placed)
        old_trade = ExternalTrade(
            "1", NOW - timedelta(seconds=1), Side.BUY, D("103"), D("1")
        )
        self.assertEqual(
            broker.process_external_flow(market(2, trades=(old_trade,))), []
        )
        self.assertEqual(placed.remaining, D("0.1"))

    def test_unique_later_taker_trade_creates_hypothetical_paper_fill(self):
        config = replace(
            Config(),
            initial_base=D("1"),
            max_base=D("2"),
            target_base=D("1"),
            amount_step=D("0.001"),
            min_order_notional=D("1"),
            base_order_amount=D("0.1"),
            max_fill_participation=D("0.2"),
        )
        broker = PaperBroker(config)
        broker.place(Quote(Side.SELL, D("102"), D("0.1")), market())
        later = ExternalTrade(
            "2", NOW + timedelta(seconds=1), Side.BUY, D("102"), D("0.25")
        )
        fills = broker.process_external_flow(market(2, trades=(later,)))
        self.assertEqual(len(fills), 1)
        self.assertEqual(fills[0].quantity, D("0.05"))
        self.assertEqual(fills[0].timestamp, later.timestamp)
        self.assertEqual(broker.base_balance, D("0.95"))

    def test_incomplete_flow_never_fills_and_pauses_engine(self):
        engine = MakerEngine(
            replace(
                Config(), min_order_notional=D("0.01"), max_market_spread_bps=D("300")
            ),
            require_verified_flow=True,
        )
        engine.on_tick(market(0, trades=(), available=False))
        self.assertEqual(len(engine.broker.orders), 0)
        self.assertEqual(
            engine.report()["rolling_5m_flow_data_coverage"], "unavailable"
        )
        engine.on_tick(market(3, trades=()))
        self.assertGreater(len(engine.broker.orders), 0)
        engine.on_tick(market(6, trades=(), available=False))
        self.assertEqual(len(engine.broker.orders), 0)
        self.assertIsNone(engine.report()["rolling_5m_external_base"])
        self.assertEqual(engine.report()["trade_feed_status"], "bootstrap")

    def test_flow_error_cancels_paper_quotes(self):
        engine = MakerEngine(
            replace(
                Config(), min_order_notional=D("0.01"), max_market_spread_bps=D("300")
            ),
            require_verified_flow=True,
        )
        engine.on_tick(market(0, trades=()))
        self.assertTrue(engine.broker.orders)
        engine.on_data_error(NOW + timedelta(seconds=1), "network timeout")
        self.assertFalse(engine.broker.orders)

    def test_cross_tick_duplicate_id_halts(self):
        engine = MakerEngine(
            replace(
                Config(), min_order_notional=D("0.01"), max_market_spread_bps=D("300")
            ),
            require_verified_flow=True,
        )
        t = ExternalTrade(
            "42", NOW + timedelta(seconds=1), Side.BUY, D("102"), D("0.01")
        )
        engine.on_tick(market(2, trades=(t,)))
        engine.on_tick(market(3, trades=(t,)))
        self.assertEqual(engine.halt_reason, "duplicate_public_trade_id")

    def test_trade_tick_rejects_mismatched_summary(self):
        event = ExternalTrade("1", NOW, Side.BUY, D("101"), D("1"))
        with self.assertRaisesRegex(ValueError, "buy volume"):
            MarketTick(NOW, "BTC/USDT", D("99"), D("101"), external_trades=(event,))

    def test_trade_tick_rejects_future_event(self):
        event = ExternalTrade(
            "1", NOW + timedelta(seconds=10), Side.BUY, D("101"), D("1")
        )
        with self.assertRaisesRegex(ValueError, "newer"):
            market(0, trades=(event,))

    def test_exact_public_notional_and_expiry_use_execution_time(self):
        meter = VolumeTracker(window_seconds=300)
        first = ExternalTrade(
            "12", NOW + timedelta(seconds=1), Side.BUY, D("120"), D("0.25")
        )
        meter.add_market_tick(market(2, trades=(first,)))
        self.assertEqual(meter.summary().observed_public_trade_quote_notional, D("30"))
        self.assertEqual(meter.summary().external_base_total, D("0.25"))
        meter.add_market_tick(market(302, trades=()))
        self.assertEqual(meter.summary().external_base_total, D("0"))
        self.assertEqual(meter.summary().external_trade_events, 0)

    def test_transport_error_marks_volume_window_partial(self):
        engine = MakerEngine(Config(), require_verified_flow=True)
        engine.on_tick(market(0, trades=()))
        engine.on_data_error(NOW + timedelta(seconds=1), "timeout")
        engine.on_data_recovered()
        engine.on_tick(market(3, trades=()))
        report = engine.report()
        self.assertEqual(report["rolling_5m_flow_data_coverage"], "partial")
        self.assertEqual(report["rolling_5m_flow_missing_ticks"], 1)
        self.assertIsNone(report["rolling_5m_external_base"])
        self.assertEqual(report["rolling_5m_observed_external_base"], "0")

    def test_cross_tick_trade_time_regression_halts(self):
        engine = MakerEngine(Config(), require_verified_flow=True)
        late = ExternalTrade(
            "20", NOW + timedelta(seconds=2), Side.BUY, D("101"), D("0.25")
        )
        earlier = ExternalTrade(
            "21", NOW + timedelta(seconds=1), Side.SELL, D("99"), D("0.3")
        )
        engine.on_tick(market(3, trades=(late,)))
        engine.on_tick(market(4, trades=(earlier,)))
        self.assertEqual(engine.halt_reason, "non_monotonic_public_trade_time")

    def test_tick_rejects_unsorted_external_events(self):
        late = ExternalTrade(
            "20", NOW + timedelta(seconds=2), Side.BUY, D("101"), D("0.25")
        )
        earlier = ExternalTrade(
            "21", NOW + timedelta(seconds=1), Side.SELL, D("99"), D("0.3")
        )
        with self.assertRaisesRegex(ValueError, "must be monotonic"):
            market(3, trades=(late, earlier))

    def test_audit_market_ticks_can_replay_deterministically(self):
        with tempfile.TemporaryDirectory() as directory:
            first = Path(directory) / "demo"
            second = Path(directory) / "replay"
            with redirect_stdout(io.StringIO()):
                self.assertEqual(
                    main(["demo", "--ticks", "25", "--out", str(first)]), 0
                )
                self.assertEqual(
                    main(
                        [
                            "replay",
                            "--file",
                            str(first / "market_ticks.jsonl"),
                            "--out",
                            str(second),
                        ]
                    ),
                    0,
                )
            report1 = json.loads((first / "report.json").read_text())
            report2 = json.loads((second / "report.json").read_text())
            self.assertEqual(report1, report2)
            self.assertEqual(
                len((first / "market_ticks.jsonl").read_text().splitlines()), 25
            )

    def test_mocked_watch_and_offline_verified_flow_replay(self):
        later_trade = ExternalTrade(
            "987", NOW + timedelta(seconds=4), Side.BUY, D("103"), D("1")
        )

        class MockReadOnlyFeed:
            def __init__(
                self, venue, symbol, *, with_24h_volume, with_trades, max_trade_pages
            ):
                self.iter = iter(
                    (
                        market(0, trades=(), available=False),
                        market(3, trades=()),
                        market(6, trades=(later_trade,)),
                    )
                )
                if venue != "kraken" or symbol != "BTC/USDT" or not with_trades:
                    raise AssertionError("Expected read-only Kraken mode")

            def poll(self):
                return next(self.iter)

            def close(self):
                return None

        with tempfile.TemporaryDirectory() as directory:
            config_path = Path(directory) / "config.json"
            config_path.write_text(
                json.dumps(
                    {
                        "initial_base": "1",
                        "target_base": "1",
                        "max_base": "2",
                        "base_order_amount": "0.1",
                        "amount_step": "0.001",
                        "min_order_notional": "0.01",
                        "max_market_spread_bps": "300",
                        "max_fill_participation": "0.5",
                    }
                )
            )
            output = Path(directory) / "watch"
            replay = Path(directory) / "replay"
            with (
                patch("liquidity_mm.cli.CcxtPublicFeed", MockReadOnlyFeed),
                patch("liquidity_mm.cli.time.sleep", return_value=None),
                redirect_stdout(io.StringIO()),
            ):
                self.assertEqual(
                    main(
                        [
                            "--config",
                            str(config_path),
                            "watch",
                            "--venue",
                            "kraken",
                            "--with-trades",
                            "--ticks",
                            "3",
                            "--out",
                            str(output),
                        ]
                    ),
                    0,
                )
                self.assertEqual(
                    main(
                        [
                            "--config",
                            str(config_path),
                            "replay",
                            "--require-verified-flow",
                            "--file",
                            str(output / "market_ticks.jsonl"),
                            "--out",
                            str(replay),
                        ]
                    ),
                    0,
                )
            report = json.loads((output / "report.json").read_text())
            self.assertEqual(report["paper_fills_count"], 1)
            self.assertEqual(report["trade_feed_status"], "complete")
            self.assertEqual(report["rolling_5m_public_trade_event_count"], 1)
            self.assertEqual(
                report["rolling_5m_observed_public_trade_quote_notional"], "103"
            )
            self.assertEqual(report["rolling_5m_flow_data_coverage"], "partial")
            self.assertEqual(report, json.loads((replay / "report.json").read_text()))

    def test_replay_refuses_to_truncate_input_market_log(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "market_ticks.jsonl"
            original = '{"hello":"world"}\n'
            path.write_text(original)
            with redirect_stdout(io.StringIO()):
                self.assertEqual(
                    main(
                        [
                            "replay",
                            "--file",
                            str(path),
                            "--out",
                            directory,
                        ]
                    ),
                    2,
                )
            self.assertEqual(path.read_text(), original)

    def test_parser_rejects_non_decimal_trade_price(self):
        with self.assertRaises(ValueError):
            tick_from_record(
                {
                    "timestamp": NOW.isoformat(),
                    "symbol": "BTC/USDT",
                    "best_bid": "99",
                    "best_ask": "101",
                    "external_trades": [
                        {
                            "trade_id": "1",
                            "timestamp": NOW.isoformat(),
                            "taker_side": "buy",
                            "price": "NaN",
                            "quantity": "1",
                        }
                    ],
                }
            )


if __name__ == "__main__":
    unittest.main()
