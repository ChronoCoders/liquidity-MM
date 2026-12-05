"""Depth queue modeling, fail-closed behavior, and localhost monitoring tests."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import urlopen

from liquidity_mm.broker import PaperBroker
from liquidity_mm.cli import main
from liquidity_mm.config import Config
from liquidity_mm.dashboard import make_handler, read_state, state_for_tick, write_state
from liquidity_mm.engine import MakerEngine
from liquidity_mm.feed import CcxtPublicFeed, tick_from_record
from liquidity_mm.model import BookLevel, D, ExternalTrade, MarketTick, Quote, Side


T0 = datetime(2026, 12, 1, tzinfo=timezone.utc)
BIDS = (
    BookLevel(D("99"), D("0.1")),
    BookLevel(D("98"), D("0.2")),
    BookLevel(D("97"), D("0.3")),
)
ASKS = (
    BookLevel(D("101"), D("0.1")),
    BookLevel(D("102"), D("0.2")),
    BookLevel(D("103"), D("0.3")),
)


def tick(sec=0, *, trades=None, available=True, depth=True):
    buyers = [t for t in (trades or ()) if t.taker_side is Side.BUY]
    sellers = [t for t in (trades or ()) if t.taker_side is Side.SELL]
    return MarketTick(
        timestamp=T0 + timedelta(seconds=sec),
        symbol="BTC/USDT",
        best_bid=D("99"),
        best_ask=D("101"),
        book_bids=BIDS if depth else None,
        book_asks=ASKS if depth else None,
        external_buy_base=sum((t.quantity for t in buyers), D("0")),
        external_sell_base=sum((t.quantity for t in sellers), D("0")),
        external_buy_high=max((t.price for t in buyers), default=None),
        external_sell_low=min((t.price for t in sellers), default=None),
        external_flow_available=available,
        external_trades=trades,
        trade_feed_status="complete" if available else "bootstrap",
    )


def make_trade(i, sec, side, price, qty):
    return ExternalTrade(str(i), T0 + timedelta(seconds=sec), side, D(price), D(qty))


def test_config():
    return replace(
        Config(),
        min_order_notional=D("0.01"),
        max_order_notional=D("1000"),
        max_base=D("1"),
        base_order_amount=D("0.01"),
        max_fill_participation=D("0.10"),
    )


class DepthValidationTests(unittest.TestCase):
    def test_valid_snapshot_and_replay_roundtrip(self):
        observed = tick()
        from dataclasses import asdict
        from liquidity_mm.model import record_json

        parsed = tick_from_record(record_json(asdict(observed)))
        self.assertEqual(parsed.book_bids, BIDS)
        self.assertEqual(parsed.book_asks, ASKS)
        self.assertEqual(parsed.spread_bps, D("200"))

    def test_one_sided_depth_rejected(self):
        with self.assertRaisesRegex(ValueError, "Both sides"):
            replace(tick(), book_asks=None)

    def test_stale_best_quote_depth_rejected(self):
        with self.assertRaisesRegex(ValueError, "does not match best"):
            replace(tick(), book_bids=BIDS[1:])

    def test_duplicate_or_unsorted_price_rejected(self):
        with self.assertRaisesRegex(ValueError, "Unsorted or repeated"):
            replace(tick(), book_bids=(BIDS[0], BIDS[0]))
        with self.assertRaisesRegex(ValueError, "Unsorted or repeated"):
            replace(tick(), book_bids=(BIDS[0], BIDS[2], BIDS[1]))

    def test_bad_level_and_unbounded_levels(self):
        for p, q in ((D("NaN"), D("2")), (D("99"), D("-1")), (D("Infinity"), D("1"))):
            with self.assertRaises(ValueError):
                BookLevel(p, q)
        with self.assertRaisesRegex(ValueError, "Invalid bid depth"):
            replace(tick(), book_bids=tuple([BIDS[0]] * 501))

    def test_invalid_replay_depth_rejected(self):
        from dataclasses import asdict
        from liquidity_mm.model import record_json

        record = record_json(asdict(tick()))
        record["book_asks"] = [["101", "0"]]
        with self.assertRaises(ValueError):
            tick_from_record(record)


class QueueBehaviorTests(unittest.TestCase):
    def test_visible_ahead_blocks_until_consumed(self):
        b = PaperBroker(test_config(), queue_model=True)
        order = b.place(Quote(Side.BUY, D("98"), D("0.01")), tick())
        self.assertIsNotNone(order)
        self.assertEqual(order.queue_status, "estimated_visible_ahead")
        self.assertEqual(order.queue_ahead_base, D("0.3"))
        # A print at 98 proves the 0.1 at 99 is gone; 0.2 same-price depth
        # absorbs 0.2 of the 0.25 and 10% of the 0.05 residual fills.
        one = tick(5, trades=(make_trade(1, 4, Side.SELL, "98", "0.25"),))
        first = b.process_external_flow(one)
        self.assertEqual([f.quantity for f in first], [D("0.005")])
        self.assertEqual(order.queue_ahead_base, D("0"))
        self.assertEqual(order.queue_better_base, D("0"))
        self.assertEqual(order.queue_same_base, D("0"))
        # A print at 97 is through the quote: the rest of the order filled.
        two = tick(10, trades=(make_trade(2, 9, Side.SELL, "97", "0.0001"),))
        fills = b.process_external_flow(two)
        self.assertEqual([f.quantity for f in fills], [D("0.005")])
        self.assertEqual(b.queue_consumed_base, D("0.3"))
        self.assertEqual(b.queue_blocked_events, 0)
        self.assertEqual(order.remaining, D("0"))

    def test_aggressive_buys_consume_ask_queue(self):
        b = PaperBroker(test_config(), queue_model=True)
        order = b.place(Quote(Side.SELL, D("102"), D("0.01")), tick())
        self.assertEqual(order.queue_ahead_base, D("0.3"))
        b.process_external_flow(
            tick(4, trades=(make_trade(3, 3, Side.BUY, "102", "0.1"),))
        )
        self.assertEqual(order.queue_better_base, D("0"))
        self.assertEqual(order.queue_same_base, D("0.1"))
        self.assertEqual(order.queue_ahead_base, D("0.1"))

    def test_out_of_observed_depth_never_fills(self):
        b = PaperBroker(test_config(), queue_model=True)
        order = b.place(Quote(Side.BUY, D("95"), D("0.01")), tick())
        self.assertEqual(order.queue_status, "outside_observed_depth")
        self.assertIsNone(order.queue_ahead_base)
        b.process_external_flow(
            tick(5, trades=(make_trade(1, 4, Side.SELL, "94", "10"),))
        )
        self.assertEqual(len(b.fills), 0)
        self.assertEqual(b.queue_unknown_placements, 1)
        self.assertEqual(b.queue_blocked_events, 1)

    def test_early_trade_and_wrong_side_do_not_consume_queue(self):
        b = PaperBroker(test_config(), queue_model=True)
        order = b.place(Quote(Side.BUY, D("98"), D("0.01")), tick(2))
        b.process_external_flow(
            tick(4, trades=(make_trade(1, 1, Side.SELL, "98", "10"),))
        )
        b.process_external_flow(
            tick(8, trades=(make_trade(2, 7, Side.BUY, "102", "10"),))
        )
        self.assertEqual(order.queue_ahead_base, D("0.3"))

    def test_missing_depth_pauses_and_cancels_quotes(self):
        c = replace(
            test_config(),
            half_spread_bps=D("100"),
            quote_refresh_bps=D("10000"),
            max_market_spread_bps=D("300"),
        )
        engine = MakerEngine(c, require_verified_flow=True, queue_model=True)
        engine.on_tick(tick(0, trades=()))
        self.assertGreater(len(engine.broker.orders), 0)
        engine.on_tick(tick(5, trades=(), depth=False))
        self.assertEqual(len(engine.broker.orders), 0)
        self.assertEqual(
            engine.report()["cancel_reason_counts"]["book_depth_unavailable"], 2
        )
        self.assertIn(
            "book_depth_unavailable", [e.get("reason") for e in engine.events]
        )

    def test_trade_feed_bootstrap_pauses(self):
        engine = MakerEngine(
            test_config(), require_verified_flow=True, queue_model=True
        )
        engine.on_tick(tick(0, trades=(), available=False))
        self.assertEqual(len(engine.broker.orders), 0)
        self.assertEqual(engine.report()["trade_feed_status"], "bootstrap")

    def test_requires_verified_events(self):
        with self.assertRaisesRegex(ValueError, "verified"):
            MakerEngine(test_config(), queue_model=True)

    def test_queue_replay_deterministic(self):
        from dataclasses import asdict
        from liquidity_mm.model import record_json

        entries = [
            tick(0, trades=()),
            tick(5, trades=(make_trade(1, 4, Side.SELL, "97", "0.4"),)),
            tick(10, trades=(make_trade(2, 9, Side.BUY, "103", "0.4"),)),
        ]
        with tempfile.TemporaryDirectory() as temp:
            src = Path(temp) / "ticks.jsonl"
            src.write_text(
                "".join(json.dumps(record_json(asdict(t))) + "\n" for t in entries),
                encoding="utf-8",
            )
            one = Path(temp) / "one"
            two = Path(temp) / "two"
            self.assertEqual(
                main(
                    ["replay", "--file", str(src), "--queue-model", "--out", str(one)]
                ),
                0,
            )
            self.assertEqual(
                main(
                    ["replay", "--file", str(src), "--queue-model", "--out", str(two)]
                ),
                0,
            )
            for name in ("report.json", "events.jsonl", "paper_fills.csv"):
                self.assertEqual((one / name).read_bytes(), (two / name).read_bytes())
            self.assertTrue(
                json.loads((one / "report.json").read_text())["queue_model_enabled"]
            )

    def test_book_only_rejects_queue_flag(self):
        with tempfile.TemporaryDirectory() as path:
            self.assertEqual(main(["watch", "--queue-model", "--out", path]), 2)


class PublicAdapterDepthTests(unittest.TestCase):
    def test_mocked_public_depth_snapshot_and_trade_flow(self):
        class MockExchange:
            def fetch_order_book(self, symbol, limit):
                self.request = (symbol, limit)
                return {
                    "bids": [["99", "0.1"], ["98", "0.2"]],
                    "asks": [["101", "0.1"], ["102", "0.2"]],
                }

        feed = CcxtPublicFeed.__new__(CcxtPublicFeed)
        feed.exchange = MockExchange()
        feed.symbol = "BTC/USDT"
        feed.book_depth_levels = 100
        feed.with_24h_volume = False
        feed.trade_collector = None
        observed = feed.poll()
        self.assertEqual(feed.exchange.request, ("BTC/USDT", 100))
        self.assertEqual(observed.book_bids[0].price, D("99"))
        self.assertEqual(observed.book_asks[1].quantity, D("0.2"))


class DashboardTests(unittest.TestCase):
    def test_state_roundtrip_and_no_private_details(self):
        engine = MakerEngine(
            test_config(), require_verified_flow=True, queue_model=True
        )
        engine.on_tick(tick(0, trades=()))
        state = state_for_tick(
            engine, tick(0, trades=()), [{"timestamp": T0.isoformat(), "mid": "100"}]
        )
        self.assertEqual(state["mode"], "PAPER_ONLY")
        self.assertEqual(len(state["market"]["book_bids"]), 3)
        self.assertNotIn("API-Key", json.dumps(state))
        with tempfile.TemporaryDirectory() as tmp:
            write_state(Path(tmp), state)
            self.assertEqual(
                read_state(Path(tmp))["report"]["queue_model_enabled"], True
            )
            self.assertEqual(
                json.loads((Path(tmp) / "dashboard_state.json").read_text()), state
            )

    def test_http_local_read_only_and_404(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            write_state(directory, {"mode": "PAPER_ONLY", "report": {"ticks": 1}})
            http = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(directory))
            thread = threading.Thread(target=http.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{http.server_port}"
            try:
                with urlopen(base + "/") as resp:
                    html = resp.read().decode()
                    self.assertIn("Liquidity MM", html)
                    self.assertIn("PAPER ONLY", html)
                    self.assertIn("No credentials", html)
                    self.assertEqual(resp.headers["Cache-Control"], "no-store")
                with urlopen(base + "/api/state") as resp:
                    self.assertEqual(json.load(resp)["report"]["ticks"], 1)
                with self.assertRaises(HTTPError) as ctx:
                    urlopen(base + "/private/orders")
                self.assertEqual(ctx.exception.code, 404)
            finally:
                http.shutdown()
                http.server_close()
                thread.join(timeout=2)

    def test_invalid_state_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "dashboard_state.json").write_text('{"mode":"LIVE"}')
            with self.assertRaisesRegex(ValueError, "Invalid"):
                read_state(Path(tmp))


if __name__ == "__main__":
    unittest.main()


class QueueEvidenceTests(unittest.TestCase):
    def test_unknown_aggregate_flow_never_fills_queue_mode(self):
        c = replace(
            test_config(), max_market_spread_bps=D("300"), quote_refresh_bps=D("10000")
        )
        engine = MakerEngine(c, require_verified_flow=True, queue_model=True)
        original = tick(0, trades=())
        engine.on_tick(original)
        self.assertEqual(engine.report()["trade_feed_status"], "complete")
        b = PaperBroker(test_config(), queue_model=True)
        self.assertIsNotNone(b.place(Quote(Side.BUY, D("98"), D("0.01")), original))
        aggregate = replace(
            tick(4, trades=None), external_sell_base=D("10"), external_sell_low=D("96")
        )
        self.assertEqual(b.process_external_flow(aggregate), [])
        engine.on_tick(aggregate)
        self.assertEqual(engine.report()["paper_fills_count"], 0)
        self.assertEqual(
            engine.report()["cancel_reason_counts"]["trade_flow_not_verified"], 2
        )

    def test_inconsistent_status_rejected_even_with_events(self):
        b = PaperBroker(test_config(), queue_model=True)
        o = b.place(Quote(Side.BUY, D("98"), D("0.01")), tick(0, trades=()))
        inconsistent = replace(
            tick(5, trades=(make_trade(20, 4, Side.SELL, "98", "10"),)),
            trade_feed_status="page_limit",
        )
        self.assertEqual(b.process_external_flow(inconsistent), [])
        self.assertEqual(o.queue_ahead_base, D("0.3"))


class PackageVersionTests(unittest.TestCase):
    def test_package_version_has_one_source(self):
        import re
        import tomllib
        from pathlib import Path

        root = Path(__file__).resolve().parents[1]
        project = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
        self.assertNotIn("version", project["project"])
        self.assertEqual(
            project["tool"]["setuptools"]["dynamic"]["version"],
            {"attr": "liquidity_mm.__version__"},
        )
        sources = [
            path
            for path in (root / "src" / "liquidity_mm").iterdir()
            if path.suffix in (".py", ".html") and path.name != "__init__.py"
        ]
        self.assertGreaterEqual(len(sources), 18)
        for path in sources:
            text = path.read_text(encoding="utf-8")
            self.assertIsNone(
                re.search(r"(?<![\d.])\d+\.\d+\.\d+(?![\d.])", text), path.name
            )
