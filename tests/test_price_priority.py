"""Price-priority evidence in the paper queue model, one case per branch."""

import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone

from liquidity_mm.broker import PaperBroker
from liquidity_mm.config import Config
from liquidity_mm.model import D, BookLevel, ExternalTrade, MarketTick, Quote, Side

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


def config(**changes: object) -> Config:
    base = replace(
        Config(),
        min_order_notional=D("0.01"),
        max_order_notional=D("1000"),
        max_base=D("1"),
        base_order_amount=D("0.01"),
        max_fill_participation=D("0.10"),
    )
    return replace(base, **changes)  # type: ignore[arg-type]


def tick(
    sec: int,
    trades: tuple[ExternalTrade, ...] | None = (),
    *,
    aggregate: tuple[str, str] | None = None,
) -> MarketTick:
    if aggregate is not None:
        volume, high = aggregate
        return MarketTick(
            T0 + timedelta(seconds=sec),
            "BTC/USDT",
            D("99"),
            D("101"),
            external_buy_base=D(volume),
            external_buy_high=D(high),
            book_bids=BIDS,
            book_asks=ASKS,
        )
    trades = trades or ()
    buys = [t for t in trades if t.taker_side is Side.BUY]
    sells = [t for t in trades if t.taker_side is Side.SELL]
    return MarketTick(
        T0 + timedelta(seconds=sec),
        "BTC/USDT",
        D("99"),
        D("101"),
        external_buy_base=sum((t.quantity for t in buys), D("0")),
        external_sell_base=sum((t.quantity for t in sells), D("0")),
        external_buy_high=max((t.price for t in buys), default=None),
        external_sell_low=min((t.price for t in sells), default=None),
        external_trades=trades,
        trade_feed_status="complete",
        book_bids=BIDS,
        book_asks=ASKS,
    )


def trade(ident: str, sec: int, taker: Side, price: str, qty: str) -> ExternalTrade:
    return ExternalTrade(ident, T0 + timedelta(seconds=sec), taker, D(price), D(qty))


class BetterPriceTradeTests(unittest.TestCase):
    def test_bid_side_better_trade_depletes_only_better_depth(self) -> None:
        broker = PaperBroker(config(), queue_model=True)
        order = broker.place(Quote(Side.BUY, D("98"), D("0.01")), tick(0))
        assert order is not None
        self.assertEqual(
            (order.queue_better_base, order.queue_same_base), (D("0.1"), D("0.2"))
        )
        fills = broker.process_external_flow(
            tick(5, (trade("1", 4, Side.SELL, "99", "0.04"),))
        )
        self.assertEqual(fills, [])
        self.assertEqual(order.queue_better_base, D("0.06"))
        self.assertEqual(order.queue_same_base, D("0.2"))
        self.assertEqual(order.queue_ahead_base, D("0.26"))
        self.assertEqual(broker.queue_consumed_base, D("0.04"))
        self.assertEqual(broker.execution_diagnostics["price_not_reached"], 1)

    def test_ask_side_better_trade_is_capped_at_better_depth(self) -> None:
        broker = PaperBroker(config(), queue_model=True)
        order = broker.place(Quote(Side.SELL, D("102"), D("0.01")), tick(0))
        assert order is not None
        broker.process_external_flow(tick(5, (trade("1", 4, Side.BUY, "101", "5"),)))
        self.assertEqual(order.queue_better_base, D("0"))
        self.assertEqual(order.queue_same_base, D("0.2"))
        self.assertEqual(order.queue_ahead_base, D("0.2"))
        self.assertEqual(broker.queue_consumed_base, D("0.1"))
        self.assertEqual(broker.fills, [])

    def test_better_trade_with_unknown_queue_changes_nothing(self) -> None:
        broker = PaperBroker(config(), queue_model=True)
        order = broker.place(Quote(Side.BUY, D("95"), D("0.01")), tick(0))
        assert order is not None
        self.assertIsNone(order.queue_ahead_base)
        broker.process_external_flow(tick(5, (trade("1", 4, Side.SELL, "96", "1"),)))
        self.assertIsNone(order.queue_ahead_base)
        self.assertEqual(broker.queue_consumed_base, D("0"))

    def test_better_trade_without_queue_model_tracks_no_queue(self) -> None:
        broker = PaperBroker(config(), queue_model=False)
        order = broker.place(Quote(Side.BUY, D("98"), D("0.01")), tick(0))
        assert order is not None
        broker.process_external_flow(tick(5, (trade("1", 4, Side.SELL, "99", "1"),)))
        self.assertIsNone(order.queue_better_base)
        self.assertEqual(broker.queue_consumed_base, D("0"))
        self.assertEqual(broker.fills, [])


class AtPriceTradeTests(unittest.TestCase):
    def test_at_price_trade_clears_better_depth_then_same_depth(self) -> None:
        broker = PaperBroker(config(), queue_model=True)
        order = broker.place(Quote(Side.SELL, D("102"), D("0.01")), tick(0))
        assert order is not None
        fills = broker.process_external_flow(
            tick(5, (trade("1", 4, Side.BUY, "102", "0.3"),))
        )
        self.assertEqual([f.quantity for f in fills], [D("0.01")])
        self.assertEqual(order.queue_better_base, D("0"))
        self.assertEqual(order.queue_same_base, D("0"))
        self.assertEqual(broker.queue_consumed_base, D("0.3"))
        self.assertEqual(broker.execution_diagnostics.get("trade_through", 0), 0)

    def test_at_price_trade_absorbed_by_same_depth_blocks(self) -> None:
        broker = PaperBroker(config(), queue_model=True)
        order = broker.place(Quote(Side.BUY, D("98"), D("0.01")), tick(0))
        assert order is not None
        fills = broker.process_external_flow(
            tick(5, (trade("1", 4, Side.SELL, "98", "0.2"),))
        )
        self.assertEqual(fills, [])
        self.assertEqual(order.queue_ahead_base, D("0"))
        self.assertEqual(broker.queue_blocked_events, 1)
        self.assertEqual(broker.execution_diagnostics["queue_not_consumed"], 1)


class TradeThroughTests(unittest.TestCase):
    def test_bid_through_fills_whole_remaining_order(self) -> None:
        broker = PaperBroker(config(), queue_model=True)
        order = broker.place(Quote(Side.BUY, D("98"), D("0.01")), tick(0))
        assert order is not None
        fills = broker.process_external_flow(
            tick(5, (trade("1", 4, Side.SELL, "97", "0.00001"),))
        )
        self.assertEqual(
            [(f.side, f.quantity, f.price) for f in fills],
            [(Side.BUY, D("0.01"), D("98"))],
        )
        self.assertEqual(broker.queue_consumed_base, D("0.3"))
        self.assertEqual(broker.execution_diagnostics["trade_through"], 1)
        self.assertNotIn(order.order_id, broker.orders)

    def test_ask_through_fills_whole_remaining_order(self) -> None:
        broker = PaperBroker(config(), queue_model=True)
        order = broker.place(Quote(Side.SELL, D("102"), D("0.01")), tick(0))
        assert order is not None
        fills = broker.process_external_flow(
            tick(5, (trade("1", 4, Side.BUY, "103", "0.00001"),))
        )
        self.assertEqual(
            [(f.side, f.quantity) for f in fills], [(Side.SELL, D("0.01"))]
        )

    def test_through_with_unknown_queue_does_not_fill(self) -> None:
        broker = PaperBroker(config(), queue_model=True)
        order = broker.place(Quote(Side.BUY, D("95"), D("0.01")), tick(0))
        assert order is not None
        fills = broker.process_external_flow(
            tick(5, (trade("1", 4, Side.SELL, "94", "1"),))
        )
        self.assertEqual(fills, [])
        self.assertEqual(broker.execution_diagnostics["queue_unknown"], 1)

    def test_through_without_queue_model_fills_whole_order(self) -> None:
        broker = PaperBroker(config(), queue_model=False)
        order = broker.place(Quote(Side.BUY, D("98"), D("0.01")), tick(0))
        assert order is not None
        fills = broker.process_external_flow(
            tick(5, (trade("1", 4, Side.SELL, "97", "0.001"),))
        )
        self.assertEqual([f.quantity for f in fills], [D("0.01")])

    def test_at_price_without_queue_model_keeps_participation_cap(self) -> None:
        broker = PaperBroker(config(), queue_model=False)
        broker.place(Quote(Side.BUY, D("98"), D("0.01")), tick(0))
        fills = broker.process_external_flow(
            tick(5, (trade("1", 4, Side.SELL, "98", "0.05"),))
        )
        self.assertEqual([f.quantity for f in fills], [D("0.005")])

    def test_legacy_aggregate_high_is_not_trade_through(self) -> None:
        broker = PaperBroker(config(), queue_model=False)
        broker.place(Quote(Side.SELL, D("102"), D("0.01")), tick(0))
        fills = broker.process_external_flow(tick(5, aggregate=("0.05", "110")))
        self.assertEqual([f.quantity for f in fills], [D("0.005")])
        self.assertEqual(broker.execution_diagnostics.get("trade_through", 0), 0)

    def test_through_before_order_creation_does_not_fill(self) -> None:
        broker = PaperBroker(config(), queue_model=True)
        broker.place(Quote(Side.BUY, D("98"), D("0.01")), tick(5))
        fills = broker.process_external_flow(
            tick(6, (trade("1", 5, Side.SELL, "97", "1"),))
        )
        self.assertEqual(fills, [])
        self.assertEqual(broker.execution_diagnostics["not_after_quote_creation"], 1)

    def test_through_respects_balance_guard(self) -> None:
        broker = PaperBroker(
            config(initial_base=D("0"), target_base=D("0"), max_base=D("0.005")),
            queue_model=True,
        )
        order = broker.place(Quote(Side.BUY, D("98"), D("0.004")), tick(0))
        assert order is not None
        broker.base_balance = D("0.003")
        fills = broker.process_external_flow(
            tick(5, (trade("1", 4, Side.SELL, "97", "1"),))
        )
        self.assertEqual(fills, [])
        self.assertEqual(broker.execution_diagnostics["balance_or_inventory_guard"], 1)


if __name__ == "__main__":
    unittest.main()
