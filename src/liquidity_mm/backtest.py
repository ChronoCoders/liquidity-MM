"""Reproducible verified-flow, depth-aware paper backtests and fee scenarios."""

from __future__ import annotations

from collections import deque
from dataclasses import replace
from decimal import Decimal
import hashlib
import json
from pathlib import Path

from .config import Config
from .dashboard import state_for_tick, write_state
from .engine import MakerEngine
from .feed import replay_file
from .model import D, DataGap, MarketTick, record_json


MAX_BACKTEST_BYTES = 128 * 1024 * 1024
MAX_BACKTEST_TICKS = 50_000


def parse_fee_grid(value: str | None, baseline: Decimal) -> tuple[Decimal, ...]:
    """Strict bounded, decimal fee scenarios with baseline included."""
    if not baseline.is_finite() or not D("0") <= baseline <= D("1000"):
        raise ValueError("Baseline maker fee must be within 0..1000 bps")
    fees = [baseline]
    if value is not None:
        if not value.strip():
            raise ValueError("Fee grid cannot be empty")
        for item in value.split(","):
            token = item.strip()
            if not token or len(token) > 24:
                raise ValueError("Invalid fee scenario")
            try:
                fee = D(token)
            except Exception as exc:
                raise ValueError(f"Invalid fee scenario: {token}") from exc
            if not fee.is_finite() or not D("0") <= fee <= D("1000"):
                raise ValueError("Fee scenarios must be finite within 0..1000 bps")
            if fee not in fees:
                fees.append(fee)
    if len(fees) > 8:
        raise ValueError("At most eight fee scenarios are supported")
    return tuple(fees)


def parse_adverse_cost_grid(value: str) -> tuple[Decimal, ...]:
    """Stress costs are ex-post notional haircuts, not simulated book execution."""
    if not value.strip():
        raise ValueError("Adverse execution cost grid cannot be empty")
    levels: list[Decimal] = []
    for part in value.split(","):
        token = part.strip()
        if not token or len(token) > 24:
            raise ValueError("Invalid adverse execution cost")
        try:
            level = D(token)
        except Exception as exc:
            raise ValueError(f"Invalid adverse execution cost: {token}") from exc
        if not level.is_finite() or not D("0") <= level <= D("200"):
            raise ValueError("Adverse execution costs must be within 0..200 bps")
        if level not in levels:
            levels.append(level)
    if len(levels) > 8:
        raise ValueError("At most eight adverse execution cost levels are supported")
    return tuple(levels)


def _digest_file(filename: Path) -> str:
    digest = hashlib.sha256()
    with filename.open("rb") as handle:
        while block := handle.read(1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def _check_captured_run(source: Path) -> bool:
    """Reject known transport failures omitted from accepted-only market tick logs.

    If this is a captured run's standard filename, require finalized audit files.
    Other independently supplied JSONL data cannot be independently certified.
    """
    if source.name != "market_ticks.jsonl":
        return False
    audit_path = source.parent / "events.jsonl"
    report_path = source.parent / "report.json"
    if not audit_path.is_file() or not report_path.is_file():
        raise ValueError(
            "Captured run must have finalized events.jsonl and report.json"
        )
    if (
        audit_path.stat().st_size > 64 * 1024 * 1024
        or report_path.stat().st_size > 2_000_000
    ):
        raise ValueError("Captured audit files exceed limits")
    audit_errors = 0
    with audit_path.open(encoding="utf-8") as handle:
        for n, line in enumerate(handle, 1):
            if not line.strip():
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Malformed captured audit event at line {n}") from exc
            if not isinstance(event, dict) or "event" not in event:
                raise ValueError(f"Invalid captured audit event at line {n}")
            audit_errors += event["event"] == "data_error"
    # Every failed poll must also be in the tick log, or replay would run
    # through an interval the captured engine spent paused.
    recorded_gaps = sum(isinstance(item, DataGap) for item in replay_file(source))
    if recorded_gaps != audit_errors:
        raise ValueError(
            "Source run has transport errors omitted from tick-only replay"
        )
    try:
        report = json.loads(report_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError("Malformed captured report") from exc
    if not isinstance(report, dict) or report.get("mode") != "PAPER_ONLY":
        raise ValueError("Invalid captured run report")
    if report.get("halt_reason") is not None:
        raise ValueError("Source run halted; cannot claim uninterrupted backtest")
    return True


def _run_one(
    filename: Path, config: Config, *, trace_queue: bool = False
) -> tuple[MakerEngine, list[dict[str, str]], MarketTick | None]:
    engine = MakerEngine(
        config, require_verified_flow=True, queue_model=True, trace_queue=trace_queue
    )
    history: deque[dict[str, str]] = deque(maxlen=120)
    last_tick = None
    index = 0
    for item in replay_file(filename):
        if isinstance(item, DataGap):
            engine.on_data_error(item.timestamp, item.description)
            if engine.halt_reason:
                raise ValueError(
                    f"Backtest halted after tick {index}: {engine.halt_reason}"
                )
            continue
        tick = item
        index += 1
        if index > MAX_BACKTEST_TICKS:
            raise ValueError(f"Backtest exceeds {MAX_BACKTEST_TICKS} tick limit")
        if tick.book_bids is None or tick.book_asks is None:
            raise ValueError(f"Backtest tick {index} lacks depth: cannot assess queue")
        if tick.external_trades is None:
            raise ValueError(f"Backtest tick {index} lacks individual public trades")
        if index == 1 and tick.trade_feed_status == "bootstrap":
            pass  # History seed: included for mid reference, never fills or quotes.
        elif tick.trade_feed_status != "complete" or not tick.external_flow_available:
            raise ValueError(
                f"Backtest tick {index} has incomplete verified trade flow"
            )
        engine.on_data_recovered()
        engine.on_tick(tick)
        last_tick = tick
        history.append({"timestamp": tick.timestamp.isoformat(), "mid": str(tick.mid)})
        if engine.halt_reason:
            # Fail rather than truncate the source and report misleading completeness.
            raise ValueError(f"Backtest halted at tick {index}: {engine.halt_reason}")
    if last_tick is None:
        raise ValueError("Backtest input has no market ticks")
    engine.close()
    return engine, list(history), last_tick


def run_backtest(
    config: Config,
    *,
    filename: str | Path,
    out: str | Path,
    fee_grid: str | None = None,
    adverse_cost_grid: str = "0,1,5,10",
) -> dict[str, object]:
    """Re-run the entire paper engine for every fee setting, never adjust PnL post hoc.

    Requires individual executions and displayed depth for every input tick.
    This cannot prove executable order priority, maker fills, or live profitability.
    """
    source = Path(filename).resolve(strict=True)
    destination = Path(out).resolve()
    if not source.is_file():
        raise ValueError("Backtest input must be a file")
    if source.stat().st_size > MAX_BACKTEST_BYTES:
        raise ValueError(f"Backtest input exceeds {MAX_BACKTEST_BYTES} bytes")
    if destination == source.parent or destination in source.parents:
        raise ValueError("Backtest output must not overwrite the input directory")
    if destination.exists() and any(destination.iterdir()):
        raise ValueError("Backtest output directory must be empty")
    captured_audit_checked = _check_captured_run(source)
    fees = parse_fee_grid(fee_grid, config.maker_fee_bps)
    stress_levels = parse_adverse_cost_grid(adverse_cost_grid)
    results: list[dict[str, object]] = []
    primary = None
    for fee in fees:
        scenario_config = replace(config, maker_fee_bps=fee)
        engine, history, last_tick = _run_one(source, scenario_config)
        report = engine.report()
        results.append(
            record_json(
                {
                    "maker_fee_bps": fee,
                    "paper_fills_count": report["paper_fills_count"],
                    "pnl_quote": report["mark_to_market_pnl_quote"],
                    "fee_paid_quote": report["fee_paid_quote"],
                    "turnover_quote": report["paper_turnover_quote"],
                    "excess_vs_hold_quote": report["pnl_excess_vs_hold_quote"],
                    "max_drawdown_quote": report["max_equity_drawdown_quote"],
                    "placements": report["placements"],
                }
            )
        )
        if primary is None:
            primary = (engine, history, last_tick)
    if primary is None:
        raise ValueError("Backtest requires at least one scenario")
    engine, history, last_tick = primary
    # Export only after all scenarios validate. Guarded destination was empty.
    destination.mkdir(parents=True, exist_ok=True)
    from .cli import export  # Defer to avoid module import cycle.

    export(engine, destination)
    write_state(
        destination,
        state_for_tick(
            engine,
            last_tick,
            history,
            source_label="BACKTEST REPLAY (SOURCE UNVERIFIED)",
        ),
    )
    manifest = record_json(
        {
            "mode": "PAPER_ONLY",
            "input_file_sha256": _digest_file(source),
            "input_file_name": source.name,
            "tick_count": engine.processed_ticks,
            "baseline_maker_fee_bps": fees[0],
            "scenario_count": len(fees),
            "verified_public_executions_required": True,
            "displayed_depth_required": True,
            "captured_run_audit_checked": captured_audit_checked,
            "error_policy": "reject_missing_data_or_halt_no_truncation",
            "limitations": (
                "No exchange order queue priority, hidden liquidity, actual fills, latency, "
                "or market impact. Standalone JSONL files may omit transport errors. "
                "Fee scenarios re-run the same hypothetical execution "
                "model and do not establish future profitability."
            ),
        }
    )
    (destination / "backtest_manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    baseline_report = engine.report()
    baseline_pnl = D(baseline_report["mark_to_market_pnl_quote"])
    notional = D(baseline_report["paper_turnover_quote"])
    stress_results = [
        record_json(
            {
                "additional_adverse_cost_bps": bps,
                "additional_assumed_cost_quote": notional * bps / D("10000"),
                "pnl_after_assumed_cost_quote": baseline_pnl
                - notional * bps / D("10000"),
                "paper_fills_held_fixed": True,
                "method": "Ex-post sensitivity only, not a re-simulation or measured exchange slippage",
            }
        )
        for bps in stress_levels
    ]
    scenario_data = {
        "mode": "PAPER_ONLY",
        "scenarios": results,
        "adverse_execution_cost_stress": stress_results,
    }
    (destination / "scenarios.json").write_text(
        json.dumps(scenario_data, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return {
        "manifest": manifest,
        "baseline": baseline_report,
        "scenarios": results,
        "adverse_execution_cost_stress": stress_results,
    }
