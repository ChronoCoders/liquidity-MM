"""Entry point for paper research and explicitly armed Kraken Spot execution."""

from __future__ import annotations

import argparse
from collections import deque
from dataclasses import asdict
from datetime import datetime, timezone
import csv
import json
import logging
from pathlib import Path
import sys
import time

from .config import Config
from .backtest import run_backtest
from .sweep import run_parameter_sweep
from .queue_audit import run_queue_audit
from .book_compare import run_book_comparison
from .engine import MakerEngine
from .dashboard import serve_dashboard, state_for_tick, write_state
from .feed import CcxtPublicFeed, replay_file, synthetic_feed
from .model import DataGap, MarketTick, record_json


def export(engine: MakerEngine, destination: Path) -> None:
    destination.mkdir(parents=True, exist_ok=True)
    (destination / "report.json").write_text(
        json.dumps(engine.report(), indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    (destination / "events.jsonl").write_text(
        "".join(json.dumps(event, sort_keys=True) + "\n" for event in engine.events),
        encoding="utf-8",
    )
    with (destination / "paper_fills.csv").open(
        "w", newline="", encoding="utf-8"
    ) as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "timestamp",
                "order_id",
                "side",
                "price",
                "quantity",
                "fee_quote",
                "arrival_mid",
            ]
        )
        for fill in engine.broker.fills:
            writer.writerow(
                [
                    fill.timestamp.isoformat(),
                    fill.order_id,
                    fill.side.value,
                    str(fill.price),
                    str(fill.quantity),
                    str(fill.fee_quote),
                    str(fill.arrival_mid) if fill.arrival_mid is not None else "",
                ]
            )
    if engine.performance.equity_curve:
        with (destination / "equity_curve.csv").open(
            "w", newline="", encoding="utf-8"
        ) as handle:
            field_names = list(asdict(engine.performance.equity_curve[0]))
            curve_writer = csv.DictWriter(handle, fieldnames=field_names)
            curve_writer.writeheader()
            for point in engine.performance.equity_curve:
                curve_writer.writerow(record_json(asdict(point)))
    (destination / "effective_config.json").write_text(
        json.dumps(record_json(asdict(engine.config)), indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(
        prog="liquidity-mm",
        description="Paper research and opt-in Kraken Spot market maker",
    )
    root.add_argument("--config", default=None, help="Optional strict JSON config")
    command = root.add_subparsers(dest="command", required=True)
    demo = command.add_parser(
        "demo", help="Reproducible synthetic external market simulation"
    )
    demo.add_argument("--ticks", type=int, default=100)
    demo.add_argument("--seed", type=int, default=17)
    demo.add_argument("--out", default="runs/demo")
    replay = command.add_parser("replay", help="Historical JSONL market tick replay")
    replay.add_argument("--file", required=True)
    replay.add_argument("--out", default="runs/replay")
    replay.add_argument(
        "--require-verified-flow",
        action="store_true",
        help="Pause and cancel paper quotes on incomplete trade flow",
    )
    replay.add_argument(
        "--queue-model",
        action="store_true",
        help="Require depth snapshots and model visible liquidity ahead",
    )
    backtest = command.add_parser(
        "backtest", help="Verified public-trade/depth historical paper backtest"
    )
    backtest.add_argument(
        "--file",
        required=True,
        help="Recorded JSONL ticks with depth and individual trades",
    )
    backtest.add_argument(
        "--out", default="runs/backtest", help="New/empty output directory"
    )
    backtest.add_argument(
        "--fee-grid-bps",
        default=None,
        help="Optional comma-separated maker fee scenarios (baseline always included)",
    )
    backtest.add_argument(
        "--adverse-cost-grid-bps",
        default="0,1,5,10",
        help="Ex-post hypothetical additional adverse cost (bps), not measured slippage",
    )
    sweep = command.add_parser(
        "sweep", help="In-sample paper strategy comparison on public trades/depth"
    )
    sweep.add_argument(
        "--file",
        required=True,
        help="Recorded market_ticks.jsonl or depth-aware test JSONL",
    )
    sweep.add_argument("--out", default="runs/sweep", help="New/empty output directory")
    sweep.add_argument("--half-spread-grid-bps", default="3,6,12,18")
    sweep.add_argument("--refresh-grid-bps", default="1,5")
    sweep.add_argument("--lifetime-grid-seconds", default="2,15,30")
    compare = command.add_parser(
        "book-compare", help="Same-tape baseline vs order-book-aware paper comparison"
    )
    compare.add_argument(
        "--file", required=True, help="Verified trades/depth market ticks"
    )
    compare.add_argument(
        "--out", default="runs/book-compare", help="New/empty output directory"
    )
    queue_audit = command.add_parser(
        "queue-audit", help="Per-order depth-ahead trace on verified public replay"
    )
    queue_audit.add_argument("--file", required=True, help="Depth and trade JSONL")
    queue_audit.add_argument(
        "--out", default="runs/queue-audit", help="New/empty output directory"
    )
    queue_audit.add_argument("--half-spread-bps", default=None)
    queue_audit.add_argument("--refresh-bps", default=None)
    queue_audit.add_argument("--min-lifetime-seconds", type=int, default=None)
    watch = command.add_parser(
        "watch", help="Public CCXT order-book, paper-only quotes"
    )
    watch.add_argument("--venue", default="kraken")
    watch.add_argument("--ticks", type=int, default=20)
    watch.add_argument("--poll-seconds", type=float, default=5)
    watch.add_argument(
        "--with-24h-volume",
        action="store_true",
        help="Also query venue ticker statistics (stricter rate limits may apply)",
    )
    watch.add_argument(
        "--with-trades",
        action="store_true",
        help="Read public trades (kraken or mexc); unknown intervals do not fill",
    )
    watch.add_argument(
        "--max-trade-pages",
        type=int,
        default=3,
        help="Maximum 1000-trade pages per poll (1-10)",
    )
    watch.add_argument(
        "--queue-model",
        action="store_true",
        help="Enable the price-priority depth-ahead paper fill model",
    )
    watch.add_argument(
        "--book-depth",
        type=int,
        default=100,
        choices=(5, 10, 25, 100, 500),
        help="Public order book levels per side (default: 100)",
    )
    watch.add_argument("--out", default="runs/watch")
    command.add_parser(
        "public-check", help="Credential-free Kraken public API diagnostics"
    )
    command.add_parser("live-check", help="Read-only Kraken private account preflight")
    live = command.add_parser(
        "live", help="Explicitly armed real Kraken Spot maker orders"
    )
    live.add_argument(
        "--arm-live", required=True, help="Must equal I_UNDERSTAND_LIVE_ORDERS"
    )
    live.add_argument("--max-order-notional-quote", required=True)
    live.add_argument("--max-drawdown-quote", required=True)
    live.add_argument("--cycles", type=int, default=10)
    live.add_argument("--poll-seconds", type=int, default=10)
    live.add_argument("--out", default="runs/live-kraken")
    live.add_argument("--stop-file", default=None)
    dashboard = command.add_parser(
        "dashboard", help="Local read-only browser dashboard"
    )
    dashboard.add_argument(
        "--run",
        default="runs/kraken-queue",
        help="Run directory containing dashboard_state.json",
    )
    dashboard.add_argument(
        "--port", type=int, default=8765, help="Localhost HTTP port (default: 8765)"
    )
    return root


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    if args.command in ("public-check", "live-check"):
        try:
            from .live import LiveSafetyError, live_check, public_check

            config = Config.from_file(args.config) if args.config else Config()
            result = (
                public_check(config)
                if args.command == "public-check"
                else live_check(config)
            )
            print(json.dumps(result, indent=2, sort_keys=True))
            return 0
        except Exception as exc:
            stage = str(exc) if isinstance(exc, LiveSafetyError) else type(exc).__name__
            label = "PUBLIC CHECK" if args.command == "public-check" else "LIVE CHECK"
            print(f"ERROR: {label} FAILED ({stage})", file=sys.stderr)
            return 2
    if args.command == "live":
        try:
            from .live import LiveLimits, run_live
            from .model import dec
            import os

            if (
                args.arm_live != "I_UNDERSTAND_LIVE_ORDERS"
                or os.environ.get("LIQUIDITY_MM_LIVE") != "YES"
            ):
                raise ValueError(
                    "LIVE mode requires explicit CLI and environment activation"
                )
            config = Config.from_file(args.config) if args.config else Config()
            limits = LiveLimits(
                dec(args.max_order_notional_quote),
                dec(args.max_drawdown_quote),
                args.cycles,
                args.poll_seconds,
            )
            result = run_live(
                config,
                limits,
                Path(args.out),
                consent_token=args.arm_live,
                stop_file=Path(args.stop_file) if args.stop_file else None,
            )
            print(json.dumps(result, indent=2, sort_keys=True))
            return 0
        except BaseException as exc:
            print(
                f"ERROR: LIVE STOPPED ({type(exc).__name__}); check Kraken open orders and live audit",
                file=sys.stderr,
            )
            return 130 if isinstance(exc, KeyboardInterrupt) else 2
    if args.command == "dashboard":
        logging.basicConfig(level=logging.INFO, format="%(message)s")
        try:
            serve_dashboard(Path(args.run), port=args.port)
            return 0
        except (OSError, ValueError, KeyboardInterrupt) as exc:
            print(f"Dashboard stopped: {exc}", file=sys.stderr)
            return 2 if not isinstance(exc, KeyboardInterrupt) else 130
    if args.command == "book-compare":
        try:
            config = Config.from_file(args.config) if args.config else Config()
            result = run_book_comparison(config, filename=args.file, out=args.out)
            print(json.dumps(result, indent=2, sort_keys=True))
            return 0
        except (OSError, ValueError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2
    if args.command == "queue-audit":
        try:
            config = Config.from_file(args.config) if args.config else Config()
            result = run_queue_audit(
                config,
                filename=args.file,
                out=args.out,
                half_spread_bps=args.half_spread_bps,
                refresh_bps=args.refresh_bps,
                minimum_lifetime_seconds=args.min_lifetime_seconds,
            )
            print(json.dumps(result, indent=2, sort_keys=True))
            return 0
        except (OSError, ValueError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2
    if args.command == "sweep":
        try:
            config = Config.from_file(args.config) if args.config else Config()
            result = run_parameter_sweep(
                config,
                filename=args.file,
                out=args.out,
                spread_grid=args.half_spread_grid_bps,
                refresh_grid=args.refresh_grid_bps,
                lifetime_grid=args.lifetime_grid_seconds,
            )
            print(
                json.dumps(
                    {
                        "mode": result["mode"],
                        "scenario_count": result["scenario_count"],
                        "baseline": result["baseline"],
                        "out": str(Path(args.out).resolve()),
                    },
                    indent=2,
                    sort_keys=True,
                )
            )
            return 0
        except (OSError, ValueError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2
    if args.command == "backtest":
        try:
            config = Config.from_file(args.config) if args.config else Config()
            result = run_backtest(
                config,
                filename=args.file,
                out=args.out,
                fee_grid=args.fee_grid_bps,
                adverse_cost_grid=args.adverse_cost_grid_bps,
            )
            print(json.dumps(result, indent=2, sort_keys=True))
            return 0
        except (OSError, ValueError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2
    source: CcxtPublicFeed | None = None
    engine: MakerEngine | None = None
    market_log = None
    history: deque[dict[str, str]] = deque(maxlen=120)
    last_observed_tick = None
    try:
        config = Config.from_file(args.config) if args.config else Config()
        if args.command == "watch" and (args.poll_seconds < 1 or args.ticks <= 0):
            raise ValueError("Watch requires ticks > 0 and poll-seconds >= 1")
        if args.command == "watch" and args.with_24h_volume and args.poll_seconds < 10:
            raise ValueError("24-hour ticker polling requires poll-seconds >= 10")
        if args.command == "demo" and args.ticks < 0:
            raise ValueError("Demo tick count cannot be negative")
        use_queue = args.command in ("watch", "replay") and args.queue_model
        if use_queue and args.command == "watch" and not args.with_trades:
            raise ValueError("--queue-model requires --with-trades")
        engine = MakerEngine(
            config,
            require_verified_flow=(
                (args.command == "watch" and args.with_trades)
                or (
                    args.command == "replay"
                    and (args.require_verified_flow or use_queue)
                )
            ),
            queue_model=use_queue,
        )
        output = Path(args.out)
        source_label = (
            args.venue.upper()
            if args.command == "watch"
            else "REPLAY"
            if args.command == "replay"
            else "SYNTHETIC DEMO"
        )
        market_path = output / "market_ticks.jsonl"
        if (
            args.command == "replay"
            and Path(args.file).resolve() == market_path.resolve()
        ):
            raise ValueError("Replay input cannot overwrite its own market audit log")
        output.mkdir(parents=True, exist_ok=True)
        market_log = market_path.open("w", encoding="utf-8")

        def accept(tick: MarketTick) -> None:
            nonlocal last_observed_tick
            # Save the exact public observations used by the paper engine.
            market_log.write(
                json.dumps(record_json(asdict(tick)), sort_keys=True) + "\n"
            )
            market_log.flush()
            engine.on_tick(tick)
            last_observed_tick = tick
            history.append(record_json({"timestamp": tick.timestamp, "mid": tick.mid}))
            write_state(
                output,
                state_for_tick(
                    engine, last_observed_tick, list(history), source_label=source_label
                ),
            )

        def log_gap(gap: DataGap) -> None:
            # The failed poll is part of the capture, so a replay of this
            # file pauses the paper engine at the same point.
            market_log.write(
                json.dumps(
                    {"record": "data_error", **record_json(asdict(gap))}, sort_keys=True
                )
                + "\n"
            )
            market_log.flush()
            engine.on_data_error(gap.timestamp, gap.description)

        if args.command == "demo":
            feed = synthetic_feed(config.symbol, args.ticks, args.seed)
            for tick in feed:
                accept(tick)
                if engine.halt_reason:
                    break
        elif args.command == "replay":
            for item in replay_file(args.file):
                if isinstance(item, DataGap):
                    log_gap(item)
                else:
                    engine.on_data_recovered()
                    accept(item)
                if engine.halt_reason:
                    break
        else:
            feed_options = {}
            if args.queue_model:
                feed_options["book_depth_levels"] = args.book_depth
            source = CcxtPublicFeed(
                args.venue,
                config.symbol,
                with_24h_volume=args.with_24h_volume,
                with_trades=args.with_trades,
                max_trade_pages=args.max_trade_pages,
                **feed_options,
            )
            for tick_number in range(args.ticks):
                if tick_number > 0:
                    time.sleep(args.poll_seconds)
                try:
                    tick = source.poll()
                    engine.on_data_recovered()
                    accept(tick)
                    print(
                        f"{tick.timestamp.isoformat()} {args.venue} {config.symbol} "
                        f"bid={tick.best_bid} ask={tick.best_ask} "
                        f"open_paper_quotes={len(engine.broker.orders)} "
                        f"venue_24h_base_volume={tick.public_24h_base_volume} "
                        f"trade_feed={tick.trade_feed_status} "
                        f"external_trades={len(tick.external_trades or ())} "
                        f"external_base={tick.external_buy_base + tick.external_sell_base} "
                        f"book_levels={len(tick.book_bids or ())}/"
                        f"{len(tick.book_asks or ())} "
                        f"queue_model={engine.queue_model}",
                        flush=True,
                    )
                except Exception as exc:
                    # Venue-specific transport exceptions differ across CCXT backends.
                    log_gap(
                        DataGap(
                            datetime.now(timezone.utc), str(exc) or type(exc).__name__
                        )
                    )
                    write_state(
                        output,
                        state_for_tick(
                            engine,
                            last_observed_tick,
                            list(history),
                            source_label=source_label,
                        ),
                    )
                if engine.halt_reason:
                    break
        engine.close()
        export(engine, output)
        write_state(
            output,
            state_for_tick(
                engine, last_observed_tick, list(history), source_label=source_label
            ),
        )
        print(json.dumps(engine.report(), indent=2, sort_keys=True))
        print(f"Paper-only audit files saved to: {Path(args.out).resolve()}")
        return 2 if engine.halt_reason else 0
    except KeyboardInterrupt:
        print(
            "Interrupted. Cancelling paper quotes and writing audit files.",
            file=sys.stderr,
        )
        if engine is not None:
            engine.close()
            if hasattr(args, "out"):
                export(engine, Path(args.out))
                write_state(
                    Path(args.out),
                    state_for_tick(
                        engine,
                        last_observed_tick,
                        list(history),
                        source_label=source_label,
                    ),
                )
        return 130
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        if engine is not None:
            engine.halt(datetime.now(timezone.utc), "input_or_adapter_error")
            engine.close()
            if hasattr(args, "out"):
                export(engine, Path(args.out))
                write_state(
                    Path(args.out),
                    state_for_tick(
                        engine,
                        last_observed_tick,
                        list(history),
                        source_label=source_label,
                    ),
                )
        return 2
    finally:
        if market_log is not None:
            market_log.close()
        if source is not None:
            source.close()


if __name__ == "__main__":
    raise SystemExit(main())
