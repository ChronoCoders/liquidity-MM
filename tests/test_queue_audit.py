"""Independent queue-trace assertions; no network, credentials, or live orders."""

from __future__ import annotations

from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
import csv
import json
from pathlib import Path
import tempfile
import unittest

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
from liquidity_mm.queue_audit import run_queue_audit

START = datetime(2026, 12, 2, tzinfo=timezone.utc)


def config() -> Config:
    return Config(
        initial_quote=D("1000"),
        initial_base=D("0.05"),
        target_base=D("0.05"),
        max_base=D("0.5"),
        base_order_amount=D("0.01"),
        max_order_notional=D("100"),
        min_order_notional=D("0.5"),
        max_fill_participation=D("1"),
        half_spread_bps=D("100"),
        quote_refresh_bps=D("10000"),
        min_quote_lifetime_seconds=0,
        max_market_spread_bps=D("300"),
    )


def ticks() -> list[MarketTick]:
    market: list[MarketTick] = []
    for i in range(4):
        bid = D("99")
        ask = D("101")
        trades: tuple[ExternalTrade, ...] = ()
        if i in (1, 2):
            trades = (
                ExternalTrade(
                    f"execution-{i}",
                    START + timedelta(seconds=i * 5 - 1),
                    Side.SELL if i == 1 else Side.BUY,
                    D("99") if i == 1 else D("101"),
                    D("0.05"),
                ),
            )
        market.append(
            MarketTick(
                timestamp=START + timedelta(seconds=i * 5),
                symbol="BTC/USDT",
                best_bid=bid,
                best_ask=ask,
                external_buy_base=sum(
                    (t.quantity for t in trades if t.taker_side is Side.BUY), D("0")
                ),
                external_sell_base=sum(
                    (t.quantity for t in trades if t.taker_side is Side.SELL), D("0")
                ),
                external_buy_high=max(
                    (t.price for t in trades if t.taker_side is Side.BUY), default=None
                ),
                external_sell_low=min(
                    (t.price for t in trades if t.taker_side is Side.SELL), default=None
                ),
                external_trades=trades,
                trade_feed_status="complete",
                book_bids=tuple(BookLevel(bid - D(n), D("0.2")) for n in range(3)),
                book_asks=tuple(BookLevel(ask + D(n), D("0.2")) for n in range(3)),
            )
        )
    return market


def save_ticks(path: Path, data: list[MarketTick]) -> None:
    path.write_text(
        "".join(
            json.dumps(record_json(asdict(t)), sort_keys=True) + "\n" for t in data
        ),
        encoding="utf-8",
    )


class QueueAuditTests(unittest.TestCase):
    def test_price_contact_depletes_queue_and_traces_residual(self) -> None:
        engine = MakerEngine(
            config(), require_verified_flow=True, queue_model=True, trace_queue=True
        )
        for tick in ticks():
            engine.on_tick(tick)
        engine.close()
        rows = engine.broker.queue_trace
        placed = [row for row in rows if row["event"] == "placement"]
        contacts = [row for row in rows if row["event"] == "public_trade"]
        cancelled = [row for row in rows if row["event"] == "cancellation"]
        self.assertEqual(len(placed), 2)
        self.assertTrue(all(row["queue_initial_base"] == D("0.2") for row in placed))
        self.assertTrue(all(row["better_price_depth_base"] == 0 for row in placed))
        self.assertTrue(all(row["same_price_depth_base"] == D("0.2") for row in placed))
        self.assertEqual(
            [row["trade_id"] for row in contacts], ["execution-1", "execution-2"]
        )
        self.assertTrue(all(row["outcome"] == "queue_not_consumed" for row in contacts))
        self.assertTrue(all(row["queue_before_base"] == D("0.2") for row in contacts))
        self.assertTrue(
            all(row["queue_consumed_base"] == D("0.05") for row in contacts)
        )
        self.assertTrue(all(row["queue_after_base"] == D("0.15") for row in contacts))
        self.assertTrue(
            all(row["queue_remaining_base"] == D("0.15") for row in cancelled)
        )
        self.assertTrue(all(row["reason"] == "shutdown" for row in cancelled))
        self.assertTrue(
            all(row["timestamp"] == ticks()[-1].timestamp for row in cancelled)
        )
        self.assertEqual(engine.report()["paper_fills_count"], 0)

    def test_queue_trace_does_not_modify_execution_results(self) -> None:
        traced = MakerEngine(
            config(), require_verified_flow=True, queue_model=True, trace_queue=True
        )
        ordinary = MakerEngine(config(), require_verified_flow=True, queue_model=True)
        for tick in ticks():
            traced.on_tick(tick)
            ordinary.on_tick(tick)
        traced.close()
        ordinary.close()
        self.assertEqual(traced.report(), ordinary.report())
        self.assertEqual(ordinary.broker.queue_trace, [])
        self.assertGreater(len(traced.broker.queue_trace), 0)

    def test_files_include_source_hash_and_per_order_trace(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "sample.jsonl"
            save_ticks(source, ticks())
            result = run_queue_audit(
                config(),
                filename=source,
                out=root / "audit",
                half_spread_bps="100",
                refresh_bps="10000",
                minimum_lifetime_seconds=0,
            )
            self.assertEqual(result["public_trades"], 2)
            self.assertEqual(result["price_contacts"], 2)
            self.assertEqual(result["queue_exhausted_contacts"], 0)
            self.assertEqual(result["queue_consumed_total_base"], "0.10")
            self.assertEqual(result["queue_initial_median_base"], "0.2")
            self.assertEqual(result["queue_at_contact_remaining_median_base"], "0.15")
            self.assertEqual(result["trade_outcomes"], {"queue_not_consumed": 2})
            self.assertEqual(result["captured_run_audit_checked"], False)
            saved = json.loads((root / "audit" / "queue_audit.json").read_text())
            self.assertEqual(saved, result)
            with (root / "audit" / "queue_trace.csv").open(newline="") as handle:
                trace = list(csv.DictReader(handle))
            self.assertEqual(sum(r["event"] == "public_trade" for r in trace), 2)
            self.assertEqual(
                {r["reason"] for r in trace if r["event"] == "cancellation"},
                {"shutdown"},
            )
            again = run_queue_audit(config(), filename=source, out=root / "again")
            self.assertEqual(result, again)
            self.assertEqual(
                (root / "audit" / "queue_trace.csv").read_bytes(),
                (root / "again" / "queue_trace.csv").read_bytes(),
            )

    def test_rejects_unsafe_paths_and_incomplete_source(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "capture").mkdir()
            captured = root / "capture" / "market_ticks.jsonl"
            save_ticks(captured, ticks())
            with self.assertRaisesRegex(ValueError, "finalized"):
                run_queue_audit(config(), filename=captured, out=root / "capture_audit")
            (root / "source").mkdir()
            data = root / "source" / "sample.jsonl"
            save_ticks(data, ticks())
            with self.assertRaisesRegex(ValueError, "within source"):
                run_queue_audit(config(), filename=data, out=root)
            with self.assertRaisesRegex(ValueError, "within 0"):
                run_queue_audit(
                    config(), filename=data, out=root / "invalid", half_spread_bps="NaN"
                )
            self.assertFalse((root / "invalid").exists())
            modified = ticks()
            modified[2] = replace(modified[2], trade_feed_status="partial")
            save_ticks(data, modified)
            with self.assertRaisesRegex(ValueError, "incomplete"):
                run_queue_audit(config(), filename=data, out=root / "partial")
            self.assertFalse((root / "partial").exists())

    def test_trace_requires_queue_model(self) -> None:
        with self.assertRaisesRegex(ValueError, "Queue tracing requires"):
            MakerEngine(
                config(),
                require_verified_flow=False,
                queue_model=False,
                trace_queue=True,
            )


if __name__ == "__main__":
    unittest.main()
