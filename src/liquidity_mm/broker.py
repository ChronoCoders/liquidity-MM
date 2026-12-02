"""A deterministic paper broker with real reservations and no internal crossing."""

from __future__ import annotations

from datetime import datetime
from collections import Counter
from decimal import Decimal

from .config import Config
from .model import D, Fill, MarketTick, Order, Quote, Side, floor_step


class PaperBroker:
    """No API credentials, network calls, or live order submission are possible."""

    def __init__(self, config: Config, *, queue_model: bool = False,
                 trace_queue: bool = False) -> None:
        self.config = config
        self.queue_model = queue_model
        if trace_queue and not queue_model:
            raise ValueError("Queue tracing requires the depth-aware queue model")
        self.trace_queue = trace_queue
        self.queue_trace: list[dict[str, object]] = []
        self.queue_consumed_base = D("0")
        self.queue_blocked_events = 0
        self.queue_unknown_placements = 0
        self.base_balance = config.initial_base
        self.quote_balance = config.initial_quote
        self.orders: dict[str, Order] = {}
        self.fills: list[Fill] = []
        self._order_seq = 0
        self.cancels = 0
        self.placements = 0
        self.execution_diagnostics: Counter[str] = Counter()
        self.price_miss_distances_bps: list[Decimal] = []
        self.price_contact_volume_base = D("0")

    def _trace(self, **entry: object) -> None:
        """Bounded forensic evidence only; never changes execution decisions."""
        if not self.trace_queue:
            return
        if len(self.queue_trace) >= 100_000:
            raise ValueError("Queue trace exceeds 100000 events; analysis refused")
        self.queue_trace.append(entry)

    def _trace_trade(
        self, *, trade_id: str | None, timestamp: datetime,
        taker_side: Side, trade_price: Decimal | None, trade_quantity: Decimal,
        order: Order | None, outcome: str,
        queue_before: Decimal | None = None,
        queue_consumed: Decimal = D("0"),
        eligible_after_queue: Decimal | None = None,
    ) -> None:
        self._trace(
            event="public_trade", timestamp=timestamp, trade_id=trade_id,
            taker_side=taker_side.value, trade_price=trade_price,
            trade_quantity_base=trade_quantity,
            order_id=order.order_id if order else None,
            resting_side=order.side.value if order else None,
            quote_price=order.price if order else None,
            quote_created_at=order.created_at if order else None,
            queue_before_base=queue_before,
            queue_consumed_base=queue_consumed,
            queue_after_base=order.queue_ahead_base if order else None,
            eligible_after_queue_base=eligible_after_queue,
            outcome=outcome,
        )

    def get(self, side: Side) -> Order | None:
        return next((o for o in self.orders.values() if o.side is side), None)

    def available_quote(self) -> Decimal:
        fee = 1 + self.config.maker_fee_bps / D("10000")
        reserved = sum(
            (o.remaining * o.price * fee for o in self.orders.values() if o.side is Side.BUY),
            D("0"),
        )
        return max(D("0"), self.quote_balance - reserved)

    def available_base(self) -> Decimal:
        reserved = sum(
            (o.remaining for o in self.orders.values() if o.side is Side.SELL), D("0")
        )
        return max(D("0"), self.base_balance - reserved)

    def pending_buys(self) -> Decimal:
        return sum((o.remaining for o in self.orders.values() if o.side is Side.BUY), D("0"))

    def can_quote(self, quote: Quote, tick: MarketTick) -> bool:
        if self.get(quote.side) is not None:
            return False
        if quote.price <= 0 or quote.quantity <= 0:
            return False
        crosses_public_book = (
            quote.price >= tick.best_ask if quote.side is Side.BUY
            else quote.price <= tick.best_bid
        )
        if crosses_public_book:
            return False
        opposite = self.get(Side.SELL if quote.side is Side.BUY else Side.BUY)
        if opposite is not None:
            if quote.side is Side.BUY and quote.price >= opposite.price:
                return False
            if quote.side is Side.SELL and quote.price <= opposite.price:
                return False
        return True

    def affordable_quantity(self, quote: Quote) -> Decimal:
        c = self.config
        quantity = min(quote.quantity, c.max_order_notional / quote.price)
        if quote.side is Side.BUY:
            fee_factor = 1 + c.maker_fee_bps / D("10000")
            max_spend = self.available_quote() * c.max_quote_usage_fraction
            quantity = min(
                quantity,
                max_spend / (quote.price * fee_factor),
                c.max_base - self.base_balance - self.pending_buys(),
            )
        else:
            quantity = min(quantity, self.available_base())
        return floor_step(max(D("0"), quantity), c.amount_step)

    def place(self, quote: Quote, tick: MarketTick) -> Order | None:
        if not self.can_quote(quote, tick):
            return None
        amount = self.affordable_quantity(quote)
        if amount <= 0 or amount * quote.price < self.config.min_order_notional:
            return None
        self._order_seq += 1
        queue_ahead: Decimal | None = None
        queue_status = "disabled"
        if self.queue_model:
            levels = tick.book_bids if quote.side is Side.BUY else tick.book_asks
            if levels is None:
                queue_status = "missing_depth"
            elif (quote.side is Side.BUY and quote.price < levels[-1].price) or (
                quote.side is Side.SELL and quote.price > levels[-1].price
            ):
                queue_status = "outside_observed_depth"
            else:
                queue_ahead = sum((
                    level.quantity for level in levels
                    if (level.price >= quote.price if quote.side is Side.BUY
                        else level.price <= quote.price)
                ), D("0"))
                # Snapshot shows aggregate displayed volume only. It does not
                # reveal hidden orders or cancellations. Treat all visible
                # same/better-priced volume as ahead; do not infer priority.
                queue_status = "estimated_visible_ahead"
            if queue_ahead is None:
                self.queue_unknown_placements += 1
        if self.trace_queue:
            better = same = None
            if self.queue_model and queue_ahead is not None:
                levels = tick.book_bids if quote.side is Side.BUY else tick.book_asks
                assert levels is not None
                better = sum((level.quantity for level in levels if (
                    level.price > quote.price if quote.side is Side.BUY
                    else level.price < quote.price
                )), D("0"))
                same = sum((level.quantity for level in levels
                            if level.price == quote.price), D("0"))
                assert better + same == queue_ahead
        order = Order(
            order_id=f"PAPER-{self._order_seq:08d}", side=quote.side,
            price=quote.price, quantity=amount, remaining=amount,
            created_at=tick.timestamp,
            queue_ahead_base=queue_ahead, queue_status=queue_status,
            arrival_mid=tick.mid,
        )
        self.orders[order.order_id] = order
        self.placements += 1
        if self.trace_queue:
            self._trace(
                event="placement", timestamp=tick.timestamp,
                order_id=order.order_id, resting_side=order.side.value,
                quote_price=order.price, order_quantity_base=order.quantity,
                queue_status=order.queue_status,
                queue_initial_base=queue_ahead,
                better_price_depth_base=better, same_price_depth_base=same,
                snapshot_book_levels=len(tick.book_bids or ()) if order.side is Side.BUY
                    else len(tick.book_asks or ()),
            )
        return order

    def cancel(self, order_id: str, *, when: datetime | None = None,
               reason: str | None = None) -> bool:
        if order_id not in self.orders:
            return False
        order = self.orders[order_id]
        self._trace(
            event="cancellation", timestamp=when, reason=reason,
            order_id=order.order_id,
            resting_side=order.side.value, quote_price=order.price,
            queue_remaining_base=order.queue_ahead_base,
            order_remaining_base=order.remaining,
        )
        del self.orders[order_id]
        self.cancels += 1
        return True

    def cancel_all(self, *, when: datetime | None = None,
                   reason: str | None = None) -> int:
        count = len(self.orders)
        for order_id in list(self.orders):
            self.cancel(order_id, when=when, reason=reason)
        return count

    def cancel_non_post_only(self, tick: MarketTick) -> list[str]:
        """Fail closed when old resting quotes would cross today's public book."""
        expired: list[str] = []
        for order in list(self.orders.values()):
            if (order.side is Side.BUY and order.price >= tick.best_ask) or (
                order.side is Side.SELL and order.price <= tick.best_bid
            ):
                expired.append(order.order_id)
                self.cancel(order.order_id, when=tick.timestamp, reason="crossing_book")
        return expired

    def process_external_flow(self, tick: MarketTick) -> list[Fill]:
        """Conservative capacity-capped hypothetical fills against EXTERNAL taker flow.

        Only a trade bound crossing a resting order can cause a fill. It does not
        infer fills from candle highs/lows, strategy cancellations, or self-orders.
        These fills are simulated and are NOT evidence of executable queue priority.
        """
        new_fills: list[Fill] = []
        c = self.config
        if not tick.external_flow_available:
            return []
        # The queue estimator must never use aggregate or synthetic legacy
        # volume as proof that displayed queue-ahead liquidity was consumed.
        if self.queue_model and (tick.external_trades is None or
                                 tick.trade_feed_status != "complete"):
            return []
        if tick.external_trades is not None:
            # Per-execution timestamps rule out fills before the simulated order existed.
            flow = (
                (Side.SELL if trade.taker_side is Side.BUY else Side.BUY,
                 trade.quantity, trade.price, trade.timestamp, trade.trade_id)
                for trade in tick.external_trades
            )
        else:
            # Legacy, explicitly hypothetical aggregate scenario model.
            flow = (
                (Side.SELL, tick.external_buy_base, tick.external_buy_high, tick.timestamp, None),
                (Side.BUY, tick.external_sell_base, tick.external_sell_low, tick.timestamp, None),
            )
        for resting_side, external_volume, traded_price, trade_time, trade_id in flow:
            observed = tick.external_trades is not None
            taker_side = Side.BUY if resting_side is Side.SELL else Side.SELL

            def trace_outcome(
                outcome: str, *, queue_before: Decimal | None = None,
                consumed: Decimal = D("0"), eligible: Decimal | None = None,
            ) -> None:
                if observed and self.trace_queue:
                    self._trace_trade(
                        trade_id=trade_id, timestamp=trade_time,
                        taker_side=taker_side, trade_price=traded_price,
                        trade_quantity=external_volume, order=order,
                        outcome=outcome, queue_before=queue_before,
                        queue_consumed=consumed, eligible_after_queue=eligible,
                    )
            if observed:
                self.execution_diagnostics["public_trade_events"] += 1
            order = self.get(resting_side)
            if not order:
                if observed:
                    self.execution_diagnostics["no_opposite_resting_quote"] += 1
                trace_outcome("no_opposite_resting_quote")
                continue
            if observed:
                self.execution_diagnostics["with_opposite_resting_quote"] += 1
            if traded_price is None or external_volume <= 0 or trade_time <= order.created_at:
                if observed:
                    self.execution_diagnostics["not_after_quote_creation"] += 1
                trace_outcome("not_after_quote_creation")
                continue
            if observed:
                self.execution_diagnostics["after_quote_creation"] += 1
            crossed = (
                traded_price >= order.price if resting_side is Side.SELL
                else traded_price <= order.price
            )
            if not crossed:
                if observed:
                    self.execution_diagnostics["price_not_reached"] += 1
                    if len(self.price_miss_distances_bps) < 50000:
                        self.price_miss_distances_bps.append(
                            abs(traded_price - order.price) / order.price * D("10000")
                        )
                trace_outcome("price_not_reached")
                continue
            if observed:
                self.execution_diagnostics["price_reached"] += 1
                self.price_contact_volume_base += external_volume
            eligible_volume = external_volume
            queue_before = order.queue_ahead_base
            queue_consumed = D("0")
            if self.queue_model:
                if order.queue_ahead_base is None:
                    self.queue_blocked_events += 1
                    if observed:
                        self.execution_diagnostics["queue_unknown"] += 1
                    trace_outcome("queue_unknown", queue_before=queue_before)
                    continue
                consumed = min(order.queue_ahead_base, eligible_volume)
                queue_consumed = consumed
                order.queue_ahead_base -= consumed
                self.queue_consumed_base += consumed
                eligible_volume -= consumed
                if eligible_volume <= 0:
                    self.queue_blocked_events += 1
                    if observed:
                        self.execution_diagnostics["queue_not_consumed"] += 1
                    trace_outcome("queue_not_consumed", queue_before=queue_before,
                                  consumed=queue_consumed, eligible=eligible_volume)
                    continue
            fill_quantity = floor_step(
                min(order.remaining, eligible_volume * c.max_fill_participation),
                c.amount_step,
            )
            if fill_quantity <= 0:
                if observed:
                    self.execution_diagnostics["below_quantity_step"] += 1
                trace_outcome("below_quantity_step", queue_before=queue_before,
                              consumed=queue_consumed, eligible=eligible_volume)
                continue
            fee = fill_quantity * order.price * c.maker_fee_bps / D("10000")
            if resting_side is Side.BUY:
                cost = fill_quantity * order.price + fee
                if cost > self.quote_balance or self.base_balance + fill_quantity > c.max_base:
                    if observed:
                        self.execution_diagnostics["balance_or_inventory_guard"] += 1
                    trace_outcome("balance_or_inventory_guard", queue_before=queue_before,
                                  consumed=queue_consumed, eligible=eligible_volume)
                    continue
                self.quote_balance -= cost
                self.base_balance += fill_quantity
            else:
                if fill_quantity > self.base_balance:
                    if observed:
                        self.execution_diagnostics["balance_or_inventory_guard"] += 1
                    trace_outcome("balance_or_inventory_guard", queue_before=queue_before,
                                  consumed=queue_consumed, eligible=eligible_volume)
                    continue
                self.base_balance -= fill_quantity
                self.quote_balance += fill_quantity * order.price - fee
            order.remaining -= fill_quantity
            fill = Fill(
                order.order_id, trade_time, resting_side,
                order.price, fill_quantity, fee, order.arrival_mid,
            )
            self.fills.append(fill)
            new_fills.append(fill)
            if observed:
                self.execution_diagnostics["paper_fill_events"] += 1
            trace_outcome("paper_fill", queue_before=queue_before,
                          consumed=queue_consumed, eligible=eligible_volume)
            if order.remaining == 0:
                del self.orders[order.order_id]
        return new_fills

    def equity(self, mid: Decimal) -> Decimal:
        return self.quote_balance + self.base_balance * mid
