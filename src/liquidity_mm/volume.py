"""Separate actual external trading activity from hypothetical paper fills."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal

from .model import D, Fill, MarketTick, Side


@dataclass(frozen=True)
class VolumeSummary:
    external_buy_base: Decimal
    external_sell_base: Decimal
    external_base_total: Decimal
    external_quote_estimate: Decimal
    paper_filled_base: Decimal
    paper_filled_quote: Decimal
    coverage: str
    market_flow_available_ticks: int
    market_flow_missing_ticks: int
    external_trade_events: int
    observed_public_trade_quote_notional: Decimal
    # The paper fills are a hypothetical subset of the reported external flow.
    # They are never added to exchange-reported volume.


class VolumeTracker:
    def __init__(self, window_seconds: int = 300) -> None:
        self.window = timedelta(seconds=window_seconds)
        # Each sample is poll-bucketed; trade events retain individual timestamps in logs.
        self.samples: deque[
            tuple[datetime, Decimal, Decimal, Decimal, bool, int, Decimal]
        ] = deque()
        self.paper_fills: list[Fill] = []
        self.public_trades: deque[tuple[datetime, Side, Decimal, Decimal]] = deque()

    def add_market_tick(self, tick: MarketTick) -> None:
        # Legacy aggregates use a mid-price estimate. Verified events are
        # indexed by their own timestamps, not their REST polling timestamps.
        event_mode = tick.external_trades is not None
        estimated_quote = (tick.external_buy_base + tick.external_sell_base) * tick.mid
        self.samples.append(
            (
                tick.timestamp,
                D("0") if event_mode else tick.external_buy_base,
                D("0") if event_mode else tick.external_sell_base,
                D("0") if event_mode else estimated_quote,
                tick.external_flow_available,
                0,
                D("0"),
            )
        )
        for trade in tick.external_trades or ():
            self.public_trades.append(
                (
                    trade.timestamp,
                    trade.taker_side,
                    trade.quantity,
                    trade.price,
                )
            )
        self._expire(tick.timestamp)

    def mark_missing(self, now: datetime) -> None:
        """Record a transport/data failure as missing volume, never as zero trades."""
        self.samples.append((now, D("0"), D("0"), D("0"), False, 0, D("0")))
        self._expire(now)

    def _expire(self, now: datetime) -> None:
        while self.samples and self.samples[0][0] < now - self.window:
            self.samples.popleft()
        while self.public_trades and self.public_trades[0][0] < now - self.window:
            self.public_trades.popleft()

    def record_fills(self, fills: list[Fill]) -> None:
        self.paper_fills.extend(fills)

    def summary(self) -> VolumeSummary:
        buy = sum((s[1] for s in self.samples), D("0")) + sum(
            (t[2] for t in self.public_trades if t[1] is Side.BUY), D("0")
        )
        sell = sum((s[2] for s in self.samples), D("0")) + sum(
            (t[2] for t in self.public_trades if t[1] is Side.SELL), D("0")
        )
        observed_trade_notional = sum((t[2] * t[3] for t in self.public_trades), D("0"))
        quote = sum((s[3] for s in self.samples), D("0")) + observed_trade_notional
        paper_base = sum((f.quantity for f in self.paper_fills), D("0"))
        paper_quote = sum((f.notional for f in self.paper_fills), D("0"))
        available = sum(int(sample[4]) for sample in self.samples)
        missing = len(self.samples) - available
        coverage = (
            "unavailable" if not available else "partial" if missing else "complete"
        )
        return VolumeSummary(
            buy,
            sell,
            buy + sell,
            quote,
            paper_base,
            paper_quote,
            coverage,
            available,
            missing,
            len(self.public_trades),
            observed_trade_notional,
        )
