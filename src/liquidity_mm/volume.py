"""Separate actual external trading activity from hypothetical paper fills."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal

from .model import D, Fill, MarketTick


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
    # The paper fills are a hypothetical subset of the reported external flow.
    # They are never added to exchange-reported volume.


class VolumeTracker:
    def __init__(self, window_seconds: int = 300) -> None:
        self.window = timedelta(seconds=window_seconds)
        self.samples: deque[tuple[datetime, Decimal, Decimal, Decimal, bool]] = deque()
        self.paper_fills: list[Fill] = []

    def add_market_tick(self, tick: MarketTick) -> None:
        # Per-side estimate is bounded by the price of the corresponding trade.
        # A high/low is NOT a VWAP. Use the mid-price as a labeled estimate.
        estimated_quote = (tick.external_buy_base + tick.external_sell_base) * tick.mid
        self.samples.append((
            tick.timestamp, tick.external_buy_base, tick.external_sell_base, estimated_quote,
            tick.external_flow_available
        ))
        self._expire(tick.timestamp)

    def _expire(self, now: datetime) -> None:
        while self.samples and self.samples[0][0] < now - self.window:
            self.samples.popleft()

    def record_fills(self, fills: list[Fill]) -> None:
        self.paper_fills.extend(fills)

    def summary(self) -> VolumeSummary:
        buy = sum((s[1] for s in self.samples), D("0"))
        sell = sum((s[2] for s in self.samples), D("0"))
        quote = sum((s[3] for s in self.samples), D("0"))
        paper_base = sum((f.quantity for f in self.paper_fills), D("0"))
        paper_quote = sum((f.notional for f in self.paper_fills), D("0"))
        available = sum(int(sample[4]) for sample in self.samples)
        missing = len(self.samples) - available
        coverage = "unavailable" if not available else "partial" if missing else "complete"
        return VolumeSummary(
            buy, sell, buy + sell, quote, paper_base, paper_quote,
            coverage, available, missing,
        )
