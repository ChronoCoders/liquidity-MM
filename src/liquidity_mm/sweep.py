"""Bounded, deterministic PAPER ONLY parameter comparisons over verified public data.

Every candidate replays the exact same market observations using a fresh engine.
This is in-sample sensitivity analysis, not automated optimization or trade advice.
"""

from __future__ import annotations

from typing import Any

import csv
from dataclasses import replace
from decimal import Decimal
import json
from pathlib import Path

from .backtest import MAX_BACKTEST_BYTES, _check_captured_run, _digest_file, _run_one
from .config import Config
from .model import D, record_json

MAX_SWEEP_SCENARIOS = 48


def parse_grid(
    raw: str,
    *,
    name: str,
    baseline: Decimal,
    upper: Decimal,
    integer: bool = False,
) -> tuple[Decimal, ...]:
    """Parse bounded numeric grids; always include the current config baseline."""
    if not raw or len(raw) > 256:
        raise ValueError(f"{name} grid is empty or too long")
    values: list[Decimal] = []
    for item in raw.split(","):
        token = item.strip()
        if not token or len(token) > 20:
            raise ValueError(f"Invalid {name} grid item")
        try:
            number = D(token)
        except Exception as exc:
            raise ValueError(f"Invalid {name} grid item") from exc
        if not number.is_finite() or number < 0 or number > upper:
            raise ValueError(f"{name} must be between 0 and {upper}")
        if integer and number != number.to_integral_value():
            raise ValueError(f"{name} must be an integer number of seconds")
        if number not in values:
            values.append(number)
    if baseline not in values:
        values.append(baseline)
    if len(values) > 12:
        raise ValueError(f"{name} may contain at most 12 distinct values")
    return tuple(values)


def run_parameter_sweep(
    config: Config,
    *,
    filename: str | Path,
    out: str | Path,
    spread_grid: str = "3,6,12,18",
    refresh_grid: str = "1,5",
    lifetime_grid: str = "2,15,30",
) -> dict[str, object]:
    """Compare spread, quote refresh threshold and minimum lifetime independently.

    Fails on incomplete public trade/depth data, halted backtests, source transport
    errors, non-empty output paths or excessive search spaces. Never edits input.
    """
    source = Path(filename).resolve(strict=True)
    output = Path(out).resolve()
    if not source.is_file() or source.stat().st_size > MAX_BACKTEST_BYTES:
        raise ValueError(
            "Sweep requires a regular input file within the backtest size limit"
        )
    if (
        output == source.parent
        or output in source.parents
        or (source.name == "market_ticks.jsonl" and source.parent in output.parents)
    ):
        raise ValueError(
            "Sweep output must not be within the source directory or its parents"
        )
    if output.exists() and (not output.is_dir() or any(output.iterdir())):
        raise ValueError("Sweep output directory must be new or empty")

    half_spreads = parse_grid(
        spread_grid,
        name="half spread bps",
        baseline=config.half_spread_bps,
        upper=D("1000"),
    )
    refreshes = parse_grid(
        refresh_grid,
        name="refresh bps",
        baseline=config.quote_refresh_bps,
        upper=D("10000"),
    )
    lifetimes = parse_grid(
        lifetime_grid,
        name="minimum lifetime seconds",
        baseline=D(config.min_quote_lifetime_seconds),
        upper=D("600"),
        integer=True,
    )
    scenario_count = len(half_spreads) * len(refreshes) * len(lifetimes)
    if scenario_count > MAX_SWEEP_SCENARIOS:
        raise ValueError(f"Sweep exceeds {MAX_SWEEP_SCENARIOS} scenario limit")
    audit_checked = _check_captured_run(source)
    checksum = _digest_file(source)
    result_rows: list[dict[str, Any]] = []
    for half_spread in half_spreads:
        for refresh in refreshes:
            for lifetime in lifetimes:
                scenario = replace(
                    config,
                    half_spread_bps=half_spread,
                    quote_refresh_bps=refresh,
                    min_quote_lifetime_seconds=int(lifetime),
                )
                engine, _, _ = _run_one(source, scenario)
                report = engine.report()
                diag = report["execution_diagnostics"]
                # Account for every price-contact event at the exact decision gate.
                # This identifies why observed contact did not become a paper fill.
                terminal_gates = (
                    "queue_unknown",
                    "queue_not_consumed",
                    "below_quantity_step",
                    "balance_or_inventory_guard",
                    "paper_fill_events",
                )
                contact_outcomes = sum(diag.get(key, 0) for key in terminal_gates)
                contacts = diag.get("price_reached", 0)
                if contacts != contact_outcomes:
                    raise ValueError(
                        "Paper price-contact gate accounting is inconsistent"
                    )
                row = record_json(
                    {
                        "half_spread_bps": half_spread,
                        "quote_refresh_bps": refresh,
                        "min_quote_lifetime_seconds": int(lifetime),
                        "baseline": (
                            half_spread == config.half_spread_bps
                            and refresh == config.quote_refresh_bps
                            and lifetime == config.min_quote_lifetime_seconds
                        ),
                        "ticks": report["ticks"],
                        "public_trade_events": diag.get("public_trade_events", 0),
                        "trade_price_contacts": diag.get("price_reached", 0),
                        "trades_not_reaching_quote": diag.get("price_not_reached", 0),
                        "trades_no_opposite_quote": diag.get(
                            "no_opposite_resting_quote", 0
                        ),
                        "trades_before_quote": diag.get("not_after_quote_creation", 0),
                        "queue_not_consumed": diag.get("queue_not_consumed", 0),
                        "queue_unknown": diag.get("queue_unknown", 0),
                        "below_quantity_step": diag.get("below_quantity_step", 0),
                        "balance_or_inventory_guard": diag.get(
                            "balance_or_inventory_guard", 0
                        ),
                        "paper_fill_trade_events": diag.get("paper_fill_events", 0),
                        "price_contact_gate_accounted": contacts == contact_outcomes,
                        "price_contact_volume_base": report[
                            "verified_public_trade_price_contact_volume_base"
                        ],
                        "queue_consumed_base": report["queue_consumed_base"],
                        "paper_fills": report["paper_fills_count"],
                        "paper_turnover_quote": report["paper_turnover_quote"],
                        "paper_fees_quote": report["fee_paid_quote"],
                        "placements": report["placements"],
                        "cancellations": report["cancellations"],
                        "reprice_cancellations": report["cancel_reason_counts"].get(
                            "reprice", 0
                        ),
                        "reprice_lifetime_median_seconds": report[
                            "reprice_lifetime_median_seconds"
                        ],
                        "quote_mid_distance_bps_median": report[
                            "quote_mid_distance_bps_median"
                        ],
                        "price_miss_distance_bps_median": report[
                            "price_miss_distance_bps_median"
                        ],
                        "pnl_total_quote": report["pnl_total_reconciled_quote"],
                        "pnl_excess_vs_hold_quote": report["pnl_excess_vs_hold_quote"],
                        "max_drawdown_quote": report["max_equity_drawdown_quote"],
                        "pnl_reconciliation_error_quote": report[
                            "pnl_reconciliation_error_quote"
                        ],
                        "halt_reason": report["halt_reason"],
                    }
                )
                result_rows.append(row)
    baseline_rows = [row for row in result_rows if row["baseline"]]
    if len(baseline_rows) != 1:
        raise ValueError("Sweep must contain exactly one baseline scenario")
    summary = {
        "mode": "PAPER_ONLY",
        "analysis": "IN_SAMPLE_BACKEND_PARAMETER_SWEEP",
        "source_sha256": checksum,
        "source_file_name": source.name,
        "captured_audit_checked": audit_checked,
        "scenario_count": scenario_count,
        "scenarios_with_price_contact": sum(
            int(r["trade_price_contacts"]) > 0 for r in result_rows
        ),
        "scenarios_with_paper_fill": sum(
            int(r["paper_fills"]) > 0 for r in result_rows
        ),
        "scenarios_with_below_step_contacts": sum(
            int(r["below_quantity_step"]) > 0 for r in result_rows
        ),
        "baseline": baseline_rows[0],
        "scenarios": result_rows,
        "limitations": (
            "Contacts are counted before queue and minimum tradable quantity checks; "
            "each contact is classified into one terminal outcome. "
            "Historical sensitivity only, not a live market-making profitability estimate. "
            "Order queue rank, hidden volume, latency, market impact and exchange fills "
            "are unknown. REST observations are not an atomic replay of order events; "
            "replaying the same recording under many settings risks in-sample selection bias."
        ),
    }
    output.mkdir(parents=True, exist_ok=True)
    (output / "sweep.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    with (output / "sweep.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(result_rows[0]))
        writer.writeheader()
        writer.writerows(result_rows)
    return summary
