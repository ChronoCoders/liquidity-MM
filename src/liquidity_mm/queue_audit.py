"""Deterministic per-order visible-depth queue evidence for PAPER ONLY replays.

The output is diagnostic evidence from sampled public observations, not an
assertion of exchange queue priority, actual fillability, or profitability.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import replace
from decimal import Decimal
import csv
import json
from pathlib import Path
from statistics import median

from .backtest import MAX_BACKTEST_BYTES, _check_captured_run, _digest_file, _run_one
from .config import Config
from .model import D, record_json


TRACE_FIELDS = (
    "event",
    "timestamp",
    "trade_id",
    "taker_side",
    "trade_price",
    "trade_quantity_base",
    "order_id",
    "resting_side",
    "quote_price",
    "quote_created_at",
    "order_quantity_base",
    "queue_status",
    "queue_initial_base",
    "better_price_depth_base",
    "same_price_depth_base",
    "snapshot_book_levels",
    "queue_before_base",
    "queue_consumed_base",
    "queue_after_base",
    "eligible_after_queue_base",
    "queue_remaining_base",
    "order_remaining_base",
    "outcome",
    "reason",
)


def _strict_decimal(value: str | Decimal, *, name: str, upper: str) -> Decimal:
    if len(str(value)) > 24:
        raise ValueError(f"{name} is too long")
    try:
        result = D(str(value))
    except Exception as exc:
        raise ValueError(f"Invalid {name}") from exc
    if not result.is_finite() or not D("0") <= result <= D(upper):
        raise ValueError(f"{name} must be within 0..{upper}")
    return result


def run_queue_audit(
    config: Config,
    *,
    filename: str | Path,
    out: str | Path,
    half_spread_bps: str | Decimal | None = None,
    refresh_bps: str | Decimal | None = None,
    minimum_lifetime_seconds: int | None = None,
) -> dict[str, object]:
    """Replay one specified scenario; export immutable per-trade queue evidence."""
    source = Path(filename).resolve(strict=True)
    output = Path(out).resolve()
    if not source.is_file() or source.stat().st_size > MAX_BACKTEST_BYTES:
        raise ValueError(
            "Queue audit requires a regular file within backtest size limit"
        )
    if (
        output == source.parent
        or output in source.parents
        or (source.name == "market_ticks.jsonl" and source.parent in output.parents)
    ):
        raise ValueError(
            "Queue audit output must not overwrite or be within source directory"
        )
    if output.exists() and (not output.is_dir() or any(output.iterdir())):
        raise ValueError("Queue audit output must be a new or empty directory")
    spread = _strict_decimal(
        config.half_spread_bps if half_spread_bps is None else half_spread_bps,
        name="half spread bps",
        upper="1000",
    )
    refresh = _strict_decimal(
        config.quote_refresh_bps if refresh_bps is None else refresh_bps,
        name="refresh bps",
        upper="10000",
    )
    lifetime = (
        config.min_quote_lifetime_seconds
        if minimum_lifetime_seconds is None
        else minimum_lifetime_seconds
    )
    if (
        not isinstance(lifetime, int)
        or isinstance(lifetime, bool)
        or not 0 <= lifetime <= 600
    ):
        raise ValueError("Minimum lifetime must be an integer within 0..600 seconds")
    audited_capture = _check_captured_run(source)
    scenario = replace(
        config,
        half_spread_bps=spread,
        quote_refresh_bps=refresh,
        min_quote_lifetime_seconds=lifetime,
    )
    engine, _, _ = _run_one(source, scenario, trace_queue=True)
    report = engine.report()
    trace = engine.broker.queue_trace
    placements = [r for r in trace if r["event"] == "placement"]
    contacts = [
        r
        for r in trace
        if r["event"] == "public_trade"
        and r["outcome"]
        in (
            "queue_unknown",
            "queue_not_consumed",
            "below_quantity_step",
            "balance_or_inventory_guard",
            "paper_fill",
        )
    ]
    trade_outcomes = Counter(
        str(row["outcome"]) for row in trace if row["event"] == "public_trade"
    )
    diagnostics = report["execution_diagnostics"]
    if sum(trade_outcomes.values()) != diagnostics.get("public_trade_events", 0):
        raise ValueError("Queue trace does not account for every public trade")
    if len(contacts) != diagnostics.get("price_reached", 0):
        raise ValueError("Queue trace does not account for every price contact")
    queue_known = [
        r["queue_initial_base"]
        for r in placements
        if r["queue_initial_base"] is not None
    ]
    contact_residuals = [
        r["queue_after_base"] for r in contacts if r["queue_after_base"] is not None
    ]
    exhausted = [
        r
        for r in contacts
        if r["eligible_after_queue_base"] is not None
        and r["eligible_after_queue_base"] > 0
    ]
    cancelled = [r for r in trace if r["event"] == "cancellation"]
    remaining_on_cancel = [
        r["queue_remaining_base"]
        for r in cancelled
        if r["queue_remaining_base"] is not None
    ]
    result: dict[str, object] = record_json(
        {
            "analysis": "PAPER_ONLY_VISIBLE_QUEUE_TRACE",
            "source_name": source.name,
            "source_sha256": _digest_file(source),
            "captured_run_audit_checked": audited_capture,
            "symbol": scenario.symbol,
            "half_spread_bps": spread,
            "quote_refresh_bps": refresh,
            "min_quote_lifetime_seconds": lifetime,
            "ticks": report["ticks"],
            "paper_fills": report["paper_fills_count"],
            "paper_pnl_excess_vs_hold_quote": report["pnl_excess_vs_hold_quote"],
            "public_trades": trade_outcomes.total(),
            "trade_outcomes": dict(trade_outcomes),
            "price_contacts": len(contacts),
            "queue_exhausted_contacts": len(exhausted),
            "known_queue_placements": len(queue_known),
            "unknown_queue_placements": len(placements) - len(queue_known),
            "queue_initial_median_base": median(queue_known) if queue_known else None,
            "queue_at_contact_remaining_median_base": (
                median(contact_residuals) if contact_residuals else None
            ),
            "cancelled_orders": len(cancelled),
            "queue_at_cancel_remaining_median_base": (
                median(remaining_on_cancel) if remaining_on_cancel else None
            ),
            "queue_consumed_total_base": report["queue_consumed_base"],
            "reprice_cancellations": report["cancel_reason_counts"].get("reprice", 0),
            "trace_event_count": len(trace),
            "limitations": (
                "Public order books are sampled REST snapshots, not synchronized with trades. "
                "Initial queue includes visible same and better priced depth; hidden "
                "liquidity, queue cancellations, priority, and venue order acknowledgements "
                "are unknown. Queue consumption follows price priority evidence from public prints. "
                "Replaying observed data does not validate executable real orders or PnL."
            ),
        }
    )
    output.mkdir(parents=True, exist_ok=True)
    with (output / "queue_trace.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=TRACE_FIELDS)
        writer.writeheader()
        for row in trace:
            writer.writerow(record_json(row))
    (output / "queue_audit.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return result
