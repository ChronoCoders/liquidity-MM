"""Deterministic same-tape comparison of baseline and book-aware PAPER strategies."""

from __future__ import annotations

import csv
from dataclasses import replace
import json
from pathlib import Path

from .backtest import MAX_BACKTEST_BYTES, _check_captured_run, _digest_file, _run_one
from .config import Config
from .model import record_json


def run_book_comparison(
    config: Config, *, filename: str | Path, out: str | Path
) -> dict[str, object]:
    """Replay exactly two strategies without selecting parameters on the source."""
    source = Path(filename).resolve(strict=True)
    output = Path(out).resolve()
    if not source.is_file() or source.stat().st_size > MAX_BACKTEST_BYTES:
        raise ValueError(
            "Book comparison requires a regular input file within size limit"
        )
    if (
        output == source.parent
        or output in source.parents
        or (source.name == "market_ticks.jsonl" and source.parent in output.parents)
    ):
        raise ValueError(
            "Comparison output must not be within source directory or ancestors"
        )
    if output.exists() and (not output.is_dir() or any(output.iterdir())):
        raise ValueError("Comparison output directory must be new or empty")
    captured = _check_captured_run(source)
    digest = _digest_file(source)
    rows: list[dict[str, object]] = []
    for enabled in (False, True):
        scenario = replace(config, book_aware_enabled=enabled)
        engine, _, _ = _run_one(source, scenario)
        report = engine.report()
        diagnostics = report["execution_diagnostics"]
        contacts = diagnostics.get("price_reached", 0)
        terminal = sum(
            diagnostics.get(name, 0)
            for name in (
                "queue_unknown",
                "queue_not_consumed",
                "below_quantity_step",
                "balance_or_inventory_guard",
                "paper_fill_events",
            )
        )
        if contacts != terminal:
            raise ValueError("Inconsistent paper price-contact accounting")
        rows.append(
            record_json(
                {
                    "strategy": "book_aware" if enabled else "baseline_inventory",
                    "book_aware_enabled": enabled,
                    "half_spread_bps": scenario.half_spread_bps,
                    "quote_refresh_bps": scenario.quote_refresh_bps,
                    "min_quote_lifetime_seconds": scenario.min_quote_lifetime_seconds,
                    "book_min_edge_bps": scenario.book_min_edge_bps,
                    "book_max_improvement_bps": scenario.book_max_improvement_bps,
                    "ticks": report["ticks"],
                    "public_trade_events": diagnostics.get("public_trade_events", 0),
                    "price_contacts": contacts,
                    "queue_not_consumed": diagnostics.get("queue_not_consumed", 0),
                    "queue_unknown": diagnostics.get("queue_unknown", 0),
                    "paper_fills": report["paper_fills_count"],
                    "paper_fees_quote": report["fee_paid_quote"],
                    "paper_turnover_quote": report["paper_turnover_quote"],
                    "placements": report["placements"],
                    "cancellations": report["cancellations"],
                    "reprice_cancellations": report["cancel_reason_counts"].get(
                        "reprice", 0
                    ),
                    "book_decisions": report["book_aware_pricing"]["decisions"],
                    "book_improved_quotes": report["book_aware_pricing"][
                        "improved_quotes"
                    ],
                    "book_skipped_sides": report["book_aware_pricing"]["skipped_sides"],
                    "queue_consumed_base": report["queue_consumed_base"],
                    "quote_mid_distance_bps_median": report[
                        "quote_mid_distance_bps_median"
                    ],
                    "pnl_excess_vs_hold_quote": report["pnl_excess_vs_hold_quote"],
                    "pnl_total_quote": report["pnl_total_reconciled_quote"],
                    "max_drawdown_quote": report["max_equity_drawdown_quote"],
                    "pnl_reconciliation_error_quote": report[
                        "pnl_reconciliation_error_quote"
                    ],
                    "halt_reason": report["halt_reason"],
                }
            )
        )
    result = {
        "mode": "PAPER_ONLY",
        "analysis": "SAME_TAPE_IN_SAMPLE_BOOK_AWARE_COMPARISON",
        "source_file_name": source.name,
        "source_sha256": digest,
        "captured_audit_checked": captured,
        "strategy_count": 2,
        "scenarios": rows,
        "limitations": (
            "Both scenarios replay the same recorded public snapshots and trades. "
            "Quote selection uses only current snapshots; fills and queue position remain hypothetical. "
            "REST snapshots are non-atomic, cancellations and hidden liquidity are unknown. "
            "Neither observed price contacts nor simulated PnL are executable profitability evidence. "
            "Comparisons on the tuning sample are in-sample, not independent validation."
        ),
    }
    output.mkdir(parents=True, exist_ok=True)
    (output / "book_comparison.json").write_text(
        json.dumps(result, sort_keys=True, indent=2) + "\n", encoding="utf-8"
    )
    with (output / "book_comparison.csv").open(
        "w", encoding="utf-8", newline=""
    ) as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    return result
