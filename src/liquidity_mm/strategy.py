"""Two-sided, passive liquidity provision with inventory-sensitive reservation price."""

from __future__ import annotations

from decimal import Decimal

from .config import Config
from .book_aware import BookAwarePricing, BookChoice, edge_limits
from .model import D, MarketTick, Quote, Side, ceil_step, floor_step


class InventoryMaker:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.previous_mid: Decimal | None = None
        self.volatility_bps = D("0")
        self.book_pricing = BookAwarePricing(config)
        self.last_book_choices: dict[Side, BookChoice] = {}
        self.book_aware_decisions = 0
        self.book_aware_improvements = 0
        self.book_aware_skipped_sides = 0

    def update_market(self, tick: MarketTick) -> None:
        if self.previous_mid is not None:
            abs_return_bps = abs(tick.mid / self.previous_mid - 1) * D("10000")
            self.volatility_bps = (
                D("0.8") * self.volatility_bps + D("0.2") * abs_return_bps
            )
        self.previous_mid = tick.mid

    def generate(self, tick: MarketTick, base_balance: Decimal) -> tuple[Quote, ...]:
        c = self.config
        deviation_fraction = (base_balance - c.target_base) / c.max_base
        reservation = tick.mid * (
            1 - deviation_fraction * c.inventory_skew_bps / D("10000")
        )
        self.last_book_choices = {}
        half_spread = max(
            c.half_spread_bps,
            c.maker_fee_bps + self.volatility_bps * c.volatility_spread_factor,
        )
        max_bid, min_ask = edge_limits(c, tick.mid)
        bid = floor_step(
            min(
                reservation * (1 - half_spread / D("10000")),
                tick.best_ask - c.price_tick,
                max_bid,
            ),
            c.price_tick,
        )
        ask = ceil_step(
            max(
                reservation * (1 + half_spread / D("10000")),
                tick.best_bid + c.price_tick,
                min_ask,
            ),
            c.price_tick,
        )
        if bid <= 0 or ask <= bid:
            return ()
        # Post-only preflight: do not take the public opposite best price.
        if bid >= tick.best_ask or ask <= tick.best_bid:
            return ()
        baseline = (
            Quote(Side.BUY, bid, c.base_order_amount),
            Quote(Side.SELL, ask, c.base_order_amount),
        )
        if not c.book_aware_enabled:
            return baseline
        result: list[Quote] = []
        for quote in baseline:
            self.book_aware_decisions += 1
            choice = self.book_pricing.choose(tick, quote, reservation)
            if choice is None:
                # Book-aware pricing only improves quotes; when it cannot
                # evaluate any candidate, the baseline quote stands.
                self.book_aware_skipped_sides += 1
                result.append(quote)
                continue
            self.last_book_choices[quote.side] = choice
            if choice.selected_price != quote.price:
                self.book_aware_improvements += 1
            result.append(Quote(quote.side, choice.selected_price, quote.quantity))
        if len(result) == 2 and result[0].price >= result[1].price:
            self.book_aware_skipped_sides += 2
            self.last_book_choices = {}
            return ()
        return tuple(result)
