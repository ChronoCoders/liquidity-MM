"""Auditable paper equity, fee, cashflow, and benchmark attribution.

Values are quote-currency denominated. Nothing here measures realized exchange PnL.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from .broker import PaperBroker
from .config import Config
from .model import D, Fill, MarketTick, Side, record_json


@dataclass(frozen=True)
class EquityPoint:
    timestamp: str
    mid_quote: Decimal
    base_balance: Decimal
    quote_balance: Decimal
    equity_quote: Decimal
    hold_equity_quote: Decimal
    total_pnl_quote: Decimal
    hold_pnl_quote: Decimal
    excess_vs_hold_quote: Decimal
    fees_paid_quote: Decimal
    paper_fills_cumulative: int


class PerformanceRecorder:
    """Reconcile cash/base ledger to opening-inventory and fill contributions.

    Opening inventory basis is unknown unless explicitly supplied in Config.
    Arrival-mid shortfall is a benchmark *comparison*, not observed slippage.
    """

    def __init__(self, config: Config) -> None:
        self.config = config
        self.start_mid: Decimal | None = None
        self.last_mid: Decimal | None = None
        self.equity_curve: list[EquityPoint] = []
        self._recorded_fills = 0
        self._signed_base = D("0")
        self._signed_notional = D("0")
        self._fees = D("0")
        self._turnover = D("0")
        self._arrival_shortfall = D("0")
        self._arrival_count = 0
        self._missing_arrival = 0
        self._realized_cost_basis = D("0")
        self._basis_units = config.initial_base
        self._basis_total: Decimal | None = (
            config.initial_base * config.initial_base_cost_per_unit
            if config.initial_base_cost_per_unit is not None
            else D("0")
            if config.initial_base == 0
            else None
        )

    def _book_fill(self, fill: Fill) -> None:
        direction = D("1") if fill.side is Side.BUY else D("-1")
        self._signed_base += direction * fill.quantity
        self._signed_notional += direction * fill.notional
        self._turnover += fill.notional
        self._fees += fill.fee_quote
        if fill.arrival_mid is None:
            self._missing_arrival += 1
        else:
            self._arrival_count += 1
            self._arrival_shortfall += (
                direction * fill.quantity * (fill.price - fill.arrival_mid)
            )
        # Moving-average cost basis. Unknown initial basis is never invented.
        if self._basis_total is not None:
            if fill.side is Side.BUY:
                self._basis_total += fill.notional + fill.fee_quote
                self._basis_units += fill.quantity
            else:
                if self._basis_units < fill.quantity or self._basis_units <= 0:
                    raise ValueError("Cost basis inventory is inconsistent")
                released = self._basis_total * fill.quantity / self._basis_units
                self._realized_cost_basis += fill.notional - fill.fee_quote - released
                self._basis_total -= released
                self._basis_units -= fill.quantity

    def observe(self, tick: MarketTick, broker: PaperBroker) -> None:
        if self.start_mid is None:
            self.start_mid = tick.mid
        for fill in broker.fills[self._recorded_fills :]:
            self._book_fill(fill)
        self._recorded_fills = len(broker.fills)
        self.last_mid = tick.mid
        initial_equity = (
            self.config.initial_quote + self.config.initial_base * self.start_mid
        )
        equity = broker.equity(tick.mid)
        hold_equity = self.config.initial_quote + self.config.initial_base * tick.mid
        self.equity_curve.append(
            EquityPoint(
                timestamp=tick.timestamp.isoformat(),
                mid_quote=tick.mid,
                base_balance=broker.base_balance,
                quote_balance=broker.quote_balance,
                equity_quote=equity,
                hold_equity_quote=hold_equity,
                total_pnl_quote=equity - initial_equity,
                hold_pnl_quote=hold_equity - initial_equity,
                excess_vs_hold_quote=equity - hold_equity,
                fees_paid_quote=self._fees,
                paper_fills_cumulative=len(broker.fills),
            )
        )

    def summary(self) -> dict[str, object]:
        if self.last_mid is None or self.start_mid is None:
            return record_json(
                {
                    "performance_available": False,
                    "performance_observations": 0,
                    "cost_basis_status": "not_observed",
                    "fee_paid_quote": D("0"),
                    "realized_pnl_cost_basis_quote": None,
                    "unrealized_pnl_cost_basis_quote": None,
                }
            )
        mid = self.last_mid
        opening_pnl = self.config.initial_base * (mid - self.start_mid)
        fill_pnl = self._signed_base * mid - self._signed_notional
        total = self.equity_curve[-1].total_pnl_quote
        reconciliation = total - (opening_pnl + fill_pnl - self._fees)
        unrealized = (
            self._basis_units * mid - self._basis_total
            if self._basis_total is not None
            else None
        )
        high = self.equity_curve[0].equity_quote
        max_dd = D("0")
        for point in self.equity_curve:
            high = max(high, point.equity_quote)
            max_dd = max(max_dd, high - point.equity_quote)
        return record_json(
            {
                "performance_available": True,
                "performance_observations": len(self.equity_curve),
                "pnl_opening_inventory_mark_quote": opening_pnl,
                "pnl_paper_fills_at_end_mark_before_fees_quote": fill_pnl,
                "fee_paid_quote": self._fees,
                "pnl_total_reconciled_quote": opening_pnl + fill_pnl - self._fees,
                "pnl_reconciliation_error_quote": reconciliation,
                "pnl_hold_initial_inventory_quote": opening_pnl,
                "pnl_excess_vs_hold_quote": total - opening_pnl,
                "paper_turnover_quote": self._turnover,
                "paper_fee_bps_realized_on_turnover": (
                    self._fees / self._turnover * D("10000") if self._turnover else None
                ),
                "arrival_mid_shortfall_quote": (
                    self._arrival_shortfall if self._arrival_count else None
                ),
                "arrival_mid_shortfall_bps_on_all_fills": (
                    self._arrival_shortfall / self._turnover * D("10000")
                    if self._turnover and self._missing_arrival == 0
                    else None
                ),
                "arrival_mid_covered_fills": self._arrival_count,
                "arrival_mid_missing_fills": self._missing_arrival,
                "cost_basis_status": (
                    "provided"
                    if self.config.initial_base_cost_per_unit is not None
                    else "empty_opening_inventory"
                    if self.config.initial_base == 0
                    else "unknown_opening_inventory_cost"
                ),
                "realized_pnl_cost_basis_quote": (
                    self._realized_cost_basis if self._basis_total is not None else None
                ),
                "unrealized_pnl_cost_basis_quote": unrealized,
                "max_snapshot_equity_drawdown_quote": max_dd,
                "pnl_method": (
                    "Opening inventory mark movement + signed paper fill contributions at "
                    "latest observed mid - paper maker fees; not executable performance"
                ),
                "arrival_mid_method": (
                    "Signed paper fill price minus order-placement snapshot mid; includes "
                    "price drift, not actual exchange slippage or exchange latency"
                ),
            }
        )
