"""Maker fee plus minimum edge from mid bounds every strategy quote."""

import unittest
from dataclasses import replace
from datetime import datetime, timezone

from liquidity_mm.book_aware import edge_limits
from liquidity_mm.config import Config
from liquidity_mm.model import D, BookLevel, MarketTick, Side
from liquidity_mm.strategy import InventoryMaker

T0 = datetime(2026, 12, 1, tzinfo=timezone.utc)


def book(bid: str = "9999", ask: str = "10001") -> MarketTick:
    bids = tuple(BookLevel(D(bid) - D(i), D("1")) for i in range(60))
    asks = tuple(BookLevel(D(ask) + D(i), D("1")) for i in range(60))
    return MarketTick(T0, "BTC/USDT", D(bid), D(ask), book_bids=bids, book_asks=asks)


def settings(**changes: object) -> Config:
    base = replace(
        Config(),
        price_tick=D("0.01"),
        maker_fee_bps=D("20"),
        book_min_edge_bps=D("5"),
        half_spread_bps=D("30"),
        inventory_skew_bps=D("40"),
        initial_base=D("0.05"),
        target_base=D("0.05"),
        max_base=D("0.1"),
    )
    return replace(base, **changes)  # type: ignore[arg-type]


class EdgeFloorTests(unittest.TestCase):
    def test_edge_limits_round_away_from_mid(self) -> None:
        max_bid, min_ask = edge_limits(settings(), D("10000.005"))
        self.assertEqual(max_bid, D("9975.00"))
        self.assertEqual(min_ask, D("10025.01"))

    def test_low_inventory_skew_cannot_lift_bid_inside_floor(self) -> None:
        quotes = InventoryMaker(settings()).generate(book(), D("0"))
        bid = next(q for q in quotes if q.side is Side.BUY)
        max_bid, _ = edge_limits(settings(), book().mid)
        self.assertEqual(bid.price, max_bid)

    def test_high_inventory_skew_cannot_drop_ask_inside_floor(self) -> None:
        quotes = InventoryMaker(settings()).generate(book(), D("0.1"))
        ask = next(q for q in quotes if q.side is Side.SELL)
        _, min_ask = edge_limits(settings(), book().mid)
        self.assertEqual(ask.price, min_ask)

    def test_floor_inactive_when_spread_is_wider(self) -> None:
        c = settings(half_spread_bps=D("100"), inventory_skew_bps=D("0"))
        bid, ask = InventoryMaker(c).generate(book(), D("0.05"))
        self.assertEqual((bid.price, ask.price), (D("9900.00"), D("10100.00")))

    def test_book_aware_improvement_stops_at_floor(self) -> None:
        c = settings(
            book_aware_enabled=True,
            half_spread_bps=D("27"),
            inventory_skew_bps=D("0"),
            book_max_improvement_bps=D("100"),
            book_queue_penalty_bps_per_base=D("2"),
            book_queue_penalty_cap_bps=D("1000"),
        )
        bid, ask = InventoryMaker(c).generate(book(), D("0.05"))
        max_bid, min_ask = edge_limits(c, book().mid)
        self.assertLessEqual(bid.price, max_bid)
        self.assertGreaterEqual(ask.price, min_ask)
        self.assertGreater(bid.price, D("9973.00"))


if __name__ == "__main__":
    unittest.main()
