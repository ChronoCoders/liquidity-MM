"""Two-sided, passive liquidity provision with inventory-sensitive reservation price."""

from __future__ import annotations

from decimal import Decimal

from .config import Config
from .model import D, MarketTick, Quote, Side, ceil_step, floor_step


class InventoryMaker:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.previous_mid: Decimal | None = None
        self.volatility_bps = D("0")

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
        half_spread = max(
            c.half_spread_bps,
            c.maker_fee_bps + self.volatility_bps * c.volatility_spread_factor,
        )
        bid = floor_step(
            min(reservation * (1 - half_spread / D("10000")), tick.best_ask - c.price_tick),
            c.price_tick,
        )
        ask = ceil_step(
            max(reservation * (1 + half_spread / D("10000")), tick.best_bid + c.price_tick),
            c.price_tick,
        )
        if bid <= 0 or ask <= bid:
            return ()
        # Post-only preflight: do not take the public opposite best price.
        if bid >= tick.best_ask or ask <= tick.best_bid:
            return ()
        return (
            Quote(Side.BUY, bid, c.base_order_amount),
            Quote(Side.SELL, ask, c.base_order_amount),
        )
