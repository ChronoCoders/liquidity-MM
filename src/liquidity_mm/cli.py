"""Entry point for safe paper trading, historical replay, and public book watch."""

from __future__ import annotations

import argparse
from dataclasses import asdict
from datetime import datetime, timezone
import csv
import json
from pathlib import Path
import sys
import time

from .config import Config
from .engine import MakerEngine
from .feed import CcxtPublicFeed, replay_file, synthetic_feed
from .model import record_json


def export(engine: MakerEngine, destination: Path) -> None:
    destination.mkdir(parents=True, exist_ok=True)
    (destination / "report.json").write_text(
        json.dumps(engine.report(), indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    (destination / "events.jsonl").write_text(
        "".join(json.dumps(event, sort_keys=True) + "\n" for event in engine.events),
        encoding="utf-8",
    )
    with (destination / "paper_fills.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["timestamp", "order_id", "side", "price", "quantity", "fee_quote"])
        for fill in engine.broker.fills:
            writer.writerow([
                fill.timestamp.isoformat(), fill.order_id, fill.side.value,
                str(fill.price), str(fill.quantity), str(fill.fee_quote),
            ])
    (destination / "effective_config.json").write_text(
        json.dumps(record_json(asdict(engine.config)), indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(
        prog="liquidity-mm", description="Risk-controlled PAPER ONLY market maker"
    )
    root.add_argument("--config", default=None, help="Optional strict JSON config")
    command = root.add_subparsers(dest="command", required=True)
    demo = command.add_parser("demo", help="Reproducible synthetic external market simulation")
    demo.add_argument("--ticks", type=int, default=100)
    demo.add_argument("--seed", type=int, default=17)
    demo.add_argument("--out", default="runs/demo")
    replay = command.add_parser("replay", help="Historical JSONL market tick replay")
    replay.add_argument("--file", required=True)
    replay.add_argument("--out", default="runs/replay")
    watch = command.add_parser("watch", help="Public CCXT order-book, paper-only quotes")
    watch.add_argument("--venue", default="kraken")
    watch.add_argument("--ticks", type=int, default=20)
    watch.add_argument("--poll-seconds", type=float, default=5)
    watch.add_argument(
        "--with-24h-volume", action="store_true",
        help="Also query venue ticker statistics (stricter rate limits may apply)",
    )
    watch.add_argument("--out", default="runs/watch")
    return root


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    source: CcxtPublicFeed | None = None
    engine: MakerEngine | None = None
    try:
        config = Config.from_file(args.config) if args.config else Config()
        if args.command == "watch" and (args.poll_seconds < 1 or args.ticks <= 0):
            raise ValueError("Watch requires ticks > 0 and poll-seconds >= 1")
        if args.command == "watch" and args.with_24h_volume and args.poll_seconds < 10:
            raise ValueError("24-hour ticker polling requires poll-seconds >= 10")
        if args.command == "demo" and args.ticks < 0:
            raise ValueError("Demo tick count cannot be negative")
        engine = MakerEngine(config)
        if args.command == "demo":
            feed = synthetic_feed(config.symbol, args.ticks, args.seed)
            for tick in feed:
                engine.on_tick(tick)
                if engine.halt_reason:
                    break
        elif args.command == "replay":
            for tick in replay_file(args.file):
                engine.on_tick(tick)
                if engine.halt_reason:
                    break
        else:
            source = CcxtPublicFeed(
                args.venue, config.symbol, with_24h_volume=args.with_24h_volume
            )
            for tick_number in range(args.ticks):
                if tick_number > 0:
                    time.sleep(args.poll_seconds)
                try:
                    tick = source.poll()
                    engine.on_data_recovered()
                    engine.on_tick(tick)
                    print(
                        f"{tick.timestamp.isoformat()} {args.venue} {config.symbol} "
                        f"bid={tick.best_bid} ask={tick.best_ask} "
                        f"open_paper_quotes={len(engine.broker.orders)} "
                        f"venue_24h_base_volume={tick.public_24h_base_volume}",
                        flush=True,
                    )
                except Exception as exc:
                    # Venue-specific transport exceptions differ across CCXT backends.
                    engine.on_data_error(datetime.now(timezone.utc), str(exc))
                if engine.halt_reason:
                    break
        engine.close()
        export(engine, Path(args.out))
        print(json.dumps(engine.report(), indent=2, sort_keys=True))
        print(f"Paper-only audit files saved to: {Path(args.out).resolve()}")
        return 2 if engine.halt_reason else 0
    except KeyboardInterrupt:
        print("Interrupted. Cancelling paper quotes and writing audit files.", file=sys.stderr)
        if engine is not None:
            engine.close()
            if hasattr(args, "out"):
                export(engine, Path(args.out))
        return 130
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        if engine is not None:
            engine.halt(datetime.now(timezone.utc), "input_or_adapter_error")
            engine.close()
            if hasattr(args, "out"):
                export(engine, Path(args.out))
        return 2
    finally:
        if source is not None:
            source.close()


if __name__ == "__main__":
    raise SystemExit(main())
