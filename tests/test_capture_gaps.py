"""A failed poll loses no public trades, and capture gaps replay faithfully."""

import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from liquidity_mm import backtest
from liquidity_mm.cli import main
from liquidity_mm.feed import CcxtPublicFeed, KrakenTradeCollector, replay_file
from dataclasses import asdict

from liquidity_mm.model import D, DataGap, record_json

from test_queue_audit import config as quoting_config
from test_queue_audit import ticks as captured_ticks

from test_kraken_trades import MockExchange, trade


def feed_with(pages, books):
    exchange = MockExchange(pages)
    books = list(books)

    class Venue:
        def fetch_order_book(self, symbol, limit=5):
            return books.pop(0)

        def public_get_trades(self, params):
            return exchange.public_get_trades(params)

    feed = CcxtPublicFeed.__new__(CcxtPublicFeed)
    feed.symbol = "BTC/USDT"
    feed.exchange = Venue()
    feed.with_24h_volume = False
    feed.trade_collector = KrakenTradeCollector(feed.exchange, "XBTUSDT")
    return feed, exchange


GOOD = {"bids": [[99, 1]], "asks": [[101, 1]]}
CROSSED = {"bids": [[101, 1]], "asks": [[99, 1]]}


class FailedPollTests(unittest.TestCase):
    def test_trades_survive_a_rejected_tick(self) -> None:
        page = [trade(2, 1, "b", "102", "0.3")]
        feed, exchange = feed_with(
            [([trade(1, 0, "s")], "100"), (page, "200"), (page, "200")],
            [GOOD, CROSSED, GOOD],
        )
        feed.poll()
        with self.assertRaises(ValueError):
            feed.poll()
        retried = feed.poll()
        self.assertEqual([t.trade_id for t in retried.external_trades], ["2"])
        self.assertEqual(retried.external_buy_base, D("0.3"))
        self.assertEqual(exchange.params[-1]["since"], "100")

    def test_failed_book_fetch_leaves_cursor(self) -> None:
        page = [trade(2, 1, "b", "102", "0.3")]
        feed, exchange = feed_with(
            [([trade(1, 0, "s")], "100"), (page, "200")], [GOOD, ConnectionError, GOOD]
        )
        books = feed.exchange.fetch_order_book

        def maybe_fail(symbol, limit=5):
            book = books(symbol, limit)
            if book is ConnectionError:
                raise ConnectionError("timeout")
            return book

        feed.exchange.fetch_order_book = maybe_fail
        feed.poll()
        with self.assertRaises(ConnectionError):
            feed.poll()
        retried = feed.poll()
        self.assertEqual([t.trade_id for t in retried.external_trades], ["2"])

    def test_failed_trade_page_leaves_cursor(self) -> None:
        full = [trade(i, i, "b", "102", "0.1") for i in range(2, 4)]
        feed, exchange = feed_with(
            [([trade(1, 0, "s")], "100"), (full, "200")], [GOOD, GOOD, GOOD]
        )
        feed.trade_collector.page_size = 2
        feed.poll()
        with self.assertRaises(AssertionError):
            feed.poll()
        self.assertEqual(feed.trade_collector.cursor, "100")

    def test_rejected_bootstrap_tick_bootstraps_again(self) -> None:
        feed, exchange = feed_with(
            [([trade(1, 0, "s")], "100"), ([trade(1, 0, "s")], "100")], [CROSSED, GOOD]
        )
        with self.assertRaises(ValueError):
            feed.poll()
        self.assertIsNone(feed.trade_collector.cursor)
        self.assertEqual(feed.poll().trade_feed_status, "bootstrap")
        self.assertNotIn("since", exchange.params[-1])


class GapRecordTests(unittest.TestCase):
    def write(self, lines: list[str]) -> Path:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "ticks.jsonl"
        path.write_text("".join(line + "\n" for line in lines), encoding="utf-8")
        return path

    def test_gap_record_is_read_back(self) -> None:
        path = self.write(
            [
                '{"description": "timeout", "record": "data_error", '
                '"timestamp": "2026-12-01T00:00:03+00:00"}'
            ]
        )
        (gap,) = list(replay_file(path))
        self.assertEqual(
            gap, DataGap(datetime(2026, 12, 1, 0, 0, 3, tzinfo=timezone.utc), "timeout")
        )

    def test_malformed_gap_records_are_rejected(self) -> None:
        for record in (
            {"record": "data_error", "timestamp": "2026-12-01T00:00:03+00:00"},
            {
                "record": "other",
                "timestamp": "2026-12-01T00:00:03+00:00",
                "description": "x",
            },
            {
                "record": "data_error",
                "timestamp": "2026-12-01T00:00:03+00:00",
                "description": "",
            },
            {
                "record": "data_error",
                "timestamp": "2026-12-01T00:00:03",
                "description": "x",
            },
            {
                "record": "data_error",
                "timestamp": "2026-12-01T00:00:03+00:00",
                "description": "x",
                "extra": 1,
            },
        ):
            with self.assertRaises(ValueError, msg=str(record)):
                list(replay_file(self.write([json.dumps(record)])))

    def test_gap_requires_timezone_and_description(self) -> None:
        with self.assertRaises(ValueError):
            DataGap(datetime(2026, 12, 1), "x")
        with self.assertRaises(ValueError):
            DataGap(datetime(2026, 12, 1, tzinfo=timezone.utc), "")


class CaptureReplayTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def watch(self, script: list[object], out: str) -> Path:
        steps = list(script)

        class StubFeed:
            def __init__(self, *args: object, **kwargs: object) -> None:
                pass

            def poll(self) -> object:
                step = steps.pop(0)
                if isinstance(step, Exception):
                    raise step
                return step

            def close(self) -> None:
                pass

        settings = self.root / "config.json"
        settings.write_text(json.dumps(record_json(asdict(quoting_config()))))
        with (
            patch("liquidity_mm.cli.CcxtPublicFeed", StubFeed),
            patch("liquidity_mm.cli.time.sleep"),
        ):
            main(
                [
                    "--config",
                    str(settings),
                    "watch",
                    "--with-trades",
                    "--queue-model",
                    "--ticks",
                    str(len(script)),
                    "--out",
                    str(self.root / out),
                ]
            )
        return self.root / out

    def test_watch_records_gap_and_replay_matches(self) -> None:
        data = captured_ticks()
        run = self.watch(
            [data[0], ConnectionError("timeout"), data[1], data[2], data[3]], "watch"
        )
        gaps = [
            item
            for item in replay_file(run / "market_ticks.jsonl")
            if isinstance(item, DataGap)
        ]
        self.assertEqual([g.description for g in gaps], ["timeout"])
        events = [
            json.loads(line) for line in (run / "events.jsonl").read_text().splitlines()
        ]
        pauses = [
            e
            for e in events
            if e["event"] == "pause" and e["reason"] == "trade_feed_error"
        ]
        self.assertEqual(len(pauses), 1)
        self.assertGreater(pauses[0]["cancelled"], 0)
        replayed = self.root / "replay"
        main(
            [
                "--config",
                str(self.root / "config.json"),
                "replay",
                "--file",
                str(run / "market_ticks.jsonl"),
                "--queue-model",
                "--out",
                str(replayed),
            ]
        )
        self.assertEqual(
            (replayed / "events.jsonl").read_text(), (run / "events.jsonl").read_text()
        )
        self.assertEqual(
            (replayed / "report.json").read_text(), (run / "report.json").read_text()
        )
        self.assertEqual(
            (replayed / "market_ticks.jsonl").read_text(),
            (run / "market_ticks.jsonl").read_text(),
        )

    def test_separated_gaps_do_not_halt_live_or_replay(self) -> None:
        data = captured_ticks()
        error = ConnectionError("timeout")
        run = self.watch(
            [data[0], error, data[1], error, data[2], error, data[3]], "watch"
        )
        self.assertIsNone(json.loads((run / "report.json").read_text())["halt_reason"])
        replayed = self.root / "replay"
        main(
            [
                "--config",
                str(self.root / "config.json"),
                "replay",
                "--file",
                str(run / "market_ticks.jsonl"),
                "--queue-model",
                "--out",
                str(replayed),
            ]
        )
        self.assertEqual(
            (replayed / "report.json").read_text(), (run / "report.json").read_text()
        )
        engine, _, _ = backtest._run_one(run / "market_ticks.jsonl", quoting_config())
        self.assertIsNone(engine.halt_reason)

    def test_error_without_message_is_named_by_type(self) -> None:
        data = captured_ticks()
        run = self.watch([data[0], ConnectionError(), data[1]], "watch")
        gaps = [
            item
            for item in replay_file(run / "market_ticks.jsonl")
            if isinstance(item, DataGap)
        ]
        self.assertEqual([g.description for g in gaps], ["ConnectionError"])

    def test_capture_with_recorded_gap_is_accepted_and_replayed(self) -> None:
        data = captured_ticks()
        run = self.watch(
            [data[0], ConnectionError("timeout"), data[1], data[2], data[3]], "watch"
        )
        source = run / "market_ticks.jsonl"
        self.assertTrue(backtest._check_captured_run(source))
        engine, _, _ = backtest._run_one(source, quoting_config())
        self.assertGreater(engine.cancel_reasons["trade_feed_error"], 0)
        self.assertEqual(sum(e["event"] == "data_error" for e in engine.events), 1)

    def test_capture_missing_a_gap_record_is_rejected(self) -> None:
        data = captured_ticks()
        run = self.watch(
            [data[0], ConnectionError("timeout"), data[1], data[2], data[3]], "watch"
        )
        source = run / "market_ticks.jsonl"
        lines = source.read_text().splitlines(keepends=True)
        source.write_text("".join(line for line in lines if '"record"' not in line))
        with self.assertRaisesRegex(ValueError, "transport errors"):
            backtest._check_captured_run(source)

    def test_capture_with_unlogged_gap_record_is_rejected(self) -> None:
        data = captured_ticks()
        run = self.watch([data[0], data[1], data[2], data[3]], "watch")
        source = run / "market_ticks.jsonl"
        with source.open("a") as handle:
            handle.write(
                '{"description": "x", "record": "data_error", '
                '"timestamp": "2026-12-01T00:00:16+00:00"}\n'
            )
        with self.assertRaisesRegex(ValueError, "transport errors"):
            backtest._check_captured_run(source)

    def test_repeated_gaps_halt_the_backtest(self) -> None:
        data = captured_ticks()
        source = self.root / "ticks.jsonl"
        from test_queue_audit import save_ticks

        save_ticks(source, data[:1])
        with source.open("a") as handle:
            for second in (1, 2, 3):
                handle.write(
                    json.dumps(
                        {
                            "record": "data_error",
                            "description": "x",
                            "timestamp": f"2026-12-01T00:00:0{second}+00:00",
                        }
                    )
                    + "\n"
                )
        with self.assertRaisesRegex(ValueError, "halted"):
            backtest._run_one(source, quoting_config())


if __name__ == "__main__":
    unittest.main()
