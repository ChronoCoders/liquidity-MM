"""Bounded level-based passive quote selection using sampled visible book depth.

This is an ex-ante heuristic, not an exchange queue-priority estimator. No
future trades, private data, or inferred cancelled/hidden liquidity are used.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from .config import Config
from .model import D, MarketTick, Quote, Side, ceil_step, floor_step


@dataclass(frozen=True)
class VisibleQueue:
    ahead: Decimal | None
    status: str
    better: Decimal | None = None
    same: Decimal | None = None


def visible_queue_at(tick: MarketTick, side: Side, price: Decimal) -> VisibleQueue:
    """Visible same and better-priced depth at placement, the broker's own rule."""
    levels = tick.book_bids if side is Side.BUY else tick.book_asks
    if levels is None:
        return VisibleQueue(None, "missing_depth")
    if (side is Side.BUY and price < levels[-1].price) or (
        side is Side.SELL and price > levels[-1].price
    ):
        return VisibleQueue(None, "outside_observed_depth")
    better = sum(
        (
            level.quantity
            for level in levels
            if (level.price > price if side is Side.BUY else level.price < price)
        ),
        D("0"),
    )
    same = sum((level.quantity for level in levels if level.price == price), D("0"))
    return VisibleQueue(better + same, "estimated_visible_ahead", better, same)


def edge_limits(config: Config, mid: Decimal) -> tuple[Decimal, Decimal]:
    """Highest bid and lowest ask that keep maker fee plus minimum edge from mid.

    Live order admission applies the same floor, so no strategy quote can be
    one that admission would reject.
    """
    edge = (config.maker_fee_bps + config.book_min_edge_bps) / D("10000")
    return (
        floor_step(mid * (1 - edge), config.price_tick),
        ceil_step(mid * (1 + edge), config.price_tick),
    )


@dataclass(frozen=True)
class BookChoice:
    baseline_price: Decimal
    selected_price: Decimal
    estimated_ahead_base: Decimal
    candidate_count: int
    edge_bps: Decimal
    queue_penalty_bps: Decimal


class BookAwarePricing:
    """Adjust inventory-aware passive quotes within explicit economic bounds."""

    def __init__(self, config: Config) -> None:
        self.config = config

    def choose(
        self, tick: MarketTick, baseline: Quote, reservation: Decimal
    ) -> BookChoice | None:
        """Select a bounded price without relying on future executions.

        The net score is reservation-price distance minus a bounded penalty for
        estimated same/better displayed queue. A smaller queue is not a fill
        prediction. Never worsen the baseline quote or cross the public book.
        """
        c = self.config
        if tick.book_bids is None or tick.book_asks is None:
            return None
        tick_size = c.price_tick
        improvement = tick.mid * c.book_max_improvement_bps / D("10000")
        min_edge = max(c.book_min_edge_bps, c.maker_fee_bps)
        min_edge_quote = tick.mid * min_edge / D("10000")
        levels = tick.book_bids if baseline.side is Side.BUY else tick.book_asks
        if levels is None:
            return None
        max_bid, min_ask = edge_limits(c, tick.mid)
        candidates: set[Decimal] = {baseline.price}
        if baseline.side is Side.BUY:
            max_allowed = floor_step(
                min(
                    baseline.price + improvement,
                    reservation - min_edge_quote,
                    tick.best_ask - tick_size,
                    max_bid,
                ),
                tick_size,
            )
            if max_allowed >= baseline.price:
                candidates.add(max_allowed)
                candidates.update(
                    level.price + tick_size
                    for level in levels
                    if baseline.price < level.price + tick_size <= max_allowed
                )
            low, high = baseline.price, max_allowed
        else:
            min_allowed = ceil_step(
                max(
                    baseline.price - improvement,
                    reservation + min_edge_quote,
                    tick.best_bid + tick_size,
                    min_ask,
                ),
                tick_size,
            )
            if min_allowed <= baseline.price:
                candidates.add(min_allowed)
                candidates.update(
                    level.price - tick_size
                    for level in levels
                    if min_allowed <= level.price - tick_size < baseline.price
                )
            low, high = min_allowed, baseline.price
        valid: list[tuple[Decimal, Decimal, Decimal, Decimal, Decimal]] = []
        for price in candidates:
            crosses = (
                price >= tick.best_ask
                if baseline.side is Side.BUY
                else price <= tick.best_bid
            )
            if (
                not low <= price <= high
                or price <= 0
                or crosses
                or (price / tick_size) != (price / tick_size).to_integral_value()
            ):
                continue
            queue = visible_queue_at(tick, baseline.side, price)
            if queue.ahead is None:
                continue
            edge = (
                (
                    (reservation - price)
                    if baseline.side is Side.BUY
                    else (price - reservation)
                )
                / tick.mid
                * D("10000")
            )
            # The baseline is allowed even if inventory skew makes its edge
            # negative; improvement still must respect the configured floor.
            if price != baseline.price and edge < min_edge:
                continue
            penalty = min(
                c.book_queue_penalty_cap_bps,
                queue.ahead * c.book_queue_penalty_bps_per_base,
            )
            valid.append((edge - penalty, edge, price, penalty, queue.ahead))
        if not valid:
            return None
        # Max edge as deterministic tie-breaker preserves passive economics.
        _, edge, price, penalty, ahead = max(
            valid,
            key=lambda candidate: (
                candidate[0],
                candidate[1],
            ),
        )
        return BookChoice(baseline.price, price, ahead, len(valid), edge, penalty)
