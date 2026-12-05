"""Strict configuration validation and sensible paper-market defaults."""

from __future__ import annotations

from typing import Any

from dataclasses import dataclass, fields
from decimal import Decimal
import json
from pathlib import Path

from .model import D, dec


@dataclass(frozen=True)
class Config:
    symbol: str = "BTC/USDT"
    price_tick: Decimal = D("0.01")
    amount_step: Decimal = D("0.00001")
    min_order_notional: Decimal = D("5")
    initial_base: Decimal = D("0.05")
    initial_quote: Decimal = D("5000")
    target_base: Decimal = D("0.05")
    initial_base_cost_per_unit: Decimal | None = None
    max_base: Decimal = D("0.10")
    base_order_amount: Decimal = D("0.004")
    max_order_notional: Decimal = D("500")
    max_quote_usage_fraction: Decimal = D("0.35")
    half_spread_bps: Decimal = D("12")
    maker_fee_bps: Decimal = D("2")
    inventory_skew_bps: Decimal = D("18")
    volatility_spread_factor: Decimal = D("0.4")
    max_market_spread_bps: Decimal = D("150")
    max_tick_change_bps: Decimal = D("300")
    max_gap_seconds: int = 120
    max_drawdown_quote: Decimal = D("500")
    max_fill_participation: Decimal = D("0.10")
    quote_refresh_bps: Decimal = D("1")
    min_quote_lifetime_seconds: int = 2
    max_order_actions_per_minute: int = 40
    max_consecutive_errors: int = 3
    book_aware_enabled: bool = False
    book_min_edge_bps: Decimal = D("3")
    book_max_improvement_bps: Decimal = D("4")
    book_queue_penalty_bps_per_base: Decimal = D("4")
    book_queue_penalty_cap_bps: Decimal = D("8")

    def __post_init__(self) -> None:
        if not self.symbol or "/" not in self.symbol:
            raise ValueError("symbol must use BASE/QUOTE format")
        positive = (
            "price_tick",
            "amount_step",
            "min_order_notional",
            "base_order_amount",
            "max_order_notional",
            "max_base",
            "max_market_spread_bps",
            "max_tick_change_bps",
            "max_drawdown_quote",
            "max_fill_participation",
        )
        nonnegative = (
            "initial_base",
            "initial_quote",
            "target_base",
            "half_spread_bps",
            "maker_fee_bps",
            "inventory_skew_bps",
            "volatility_spread_factor",
            "quote_refresh_bps",
            "book_min_edge_bps",
            "book_max_improvement_bps",
            "book_queue_penalty_bps_per_base",
            "book_queue_penalty_cap_bps",
        )
        for name in positive + nonnegative:
            number = getattr(self, name)
            if not isinstance(number, Decimal) or not number.is_finite():
                raise ValueError(f"{name} must be a finite decimal")
            is_invalid = number <= 0 if name in positive else number < 0
            if is_invalid:
                raise ValueError(f"{name} outside allowed range")
        if type(self.book_aware_enabled) is not bool:
            raise ValueError("book_aware_enabled must be boolean")
        if self.book_aware_enabled and self.book_queue_penalty_cap_bps == 0:
            raise ValueError("Book-aware mode requires a positive queue penalty cap")
        for name, maximum in (
            ("book_min_edge_bps", D("1000")),
            ("book_max_improvement_bps", D("100")),
            ("book_queue_penalty_bps_per_base", D("1000")),
            ("book_queue_penalty_cap_bps", D("1000")),
        ):
            if getattr(self, name) > maximum:
                raise ValueError(f"{name} exceeds the supported safety bound")
        if self.initial_base_cost_per_unit is not None and (
            not isinstance(self.initial_base_cost_per_unit, Decimal)
            or not self.initial_base_cost_per_unit.is_finite()
            or self.initial_base_cost_per_unit <= 0
        ):
            raise ValueError(
                "initial_base_cost_per_unit must be a positive finite decimal"
            )
        if self.initial_base > self.max_base or self.target_base > self.max_base:
            raise ValueError("base inventory exceeds max_base")
        if not D("0") < self.max_quote_usage_fraction <= D("1"):
            raise ValueError("max_quote_usage_fraction must be in (0, 1]")
        if not D("0") < self.max_fill_participation <= D("1"):
            raise ValueError("max_fill_participation must be in (0, 1]")
        if self.max_gap_seconds <= 0 or self.max_order_actions_per_minute <= 0:
            raise ValueError("time/rate limits must be positive")
        if self.min_quote_lifetime_seconds < 0 or self.max_consecutive_errors <= 0:
            raise ValueError("invalid lifetime or error threshold")

    @classmethod
    def from_file(cls, filename: str | Path) -> Config:
        data = json.loads(Path(filename).read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("Configuration must be a JSON object")
        allowed = {f.name for f in fields(cls)}
        unknown = set(data) - allowed
        if unknown:
            raise ValueError(f"Unknown settings: {sorted(unknown)}")
        converted: dict[str, Any] = {}
        defaults = cls()
        for key, raw in data.items():
            default = getattr(defaults, key)
            if key == "initial_base_cost_per_unit":
                converted[key] = dec(raw) if raw is not None else None
            elif isinstance(default, bool):
                if type(raw) is not bool:
                    raise ValueError(f"{key} must be a boolean")
                converted[key] = raw
            elif isinstance(default, Decimal):
                converted[key] = dec(raw)
            elif isinstance(default, int):
                if isinstance(raw, bool) or not isinstance(raw, int):
                    raise ValueError(f"{key} must be an integer")
                converted[key] = raw
            elif isinstance(raw, str):
                converted[key] = raw
            else:
                raise ValueError(f"{key} must be a string")
        return cls(**converted)
