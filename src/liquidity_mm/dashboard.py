"""Localhost-only, read-only paper-trading monitoring dashboard.

This module cannot submit, cancel, or modify orders, nor access private APIs.
"""

from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
from pathlib import Path
from typing import Any

from . import __version__
from .engine import MakerEngine
from .model import MarketTick, record_json

logger = logging.getLogger(__name__)


def state_for_tick(
    engine: MakerEngine,
    tick: MarketTick | None,
    history: list[dict[str, str]],
    *,
    source_label: str = "OFFLINE",
) -> dict[str, Any]:
    """Build a bounded, JSON-friendly snapshot with provenance clearly marked."""
    market: dict[str, Any] | None = None
    if tick is not None:
        market = record_json(
            {
                "timestamp": tick.timestamp,
                "symbol": tick.symbol,
                "best_bid": tick.best_bid,
                "best_ask": tick.best_ask,
                "mid": tick.mid,
                "spread_bps": tick.spread_bps,
                "book_bids": [asdict(item) for item in (tick.book_bids or ())[:20]],
                "book_asks": [asdict(item) for item in (tick.book_asks or ())[:20]],
                "public_trades": [
                    asdict(item) for item in (tick.external_trades or ())[-30:]
                ],
                "trade_feed_status": tick.trade_feed_status,
            }
        )
    return record_json(
        {
            "version": __version__,
            "mode": "PAPER_ONLY",
            "market_source": source_label,
            "snapshot_generated_at": datetime.now(timezone.utc),
            "report": engine.report(),
            "market": market,
            "price_history": history[-120:],
            "equity_history": [
                asdict(p) for p in engine.performance.equity_curve[-120:]
            ],
            "open_paper_orders": [
                asdict(order) for order in engine.broker.orders.values()
            ],
            "recent_events": engine.events[-50:],
            "disclaimer": "Paper quotes and fills are hypothetical; public book/trades are observed.",
        }
    )


def write_state(run_dir: Path, state: dict[str, Any]) -> None:
    """Atomic publication so a concurrent local dashboard never sees partial JSON."""
    run_dir.mkdir(parents=True, exist_ok=True)
    path = run_dir / "dashboard_state.json"
    temporary = run_dir / ".dashboard_state.tmp"
    temporary.write_text(json.dumps(state, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(path)


def read_state(run_dir: Path) -> dict[str, Any]:
    path = run_dir / "dashboard_state.json"
    if not path.is_file():
        raise FileNotFoundError("Dashboard state not yet available")
    if path.stat().st_size > 2_000_000:
        raise ValueError("Dashboard state exceeds file size limit")
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or data.get("mode") != "PAPER_ONLY":
        raise ValueError("Invalid or unsupported dashboard state")
    return data


def make_handler(run_dir: Path) -> type[BaseHTTPRequestHandler]:
    dashboard_html = Path(__file__).with_name("dashboard.html").read_bytes()

    class DashboardHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 - required by stdlib handler
            path = self.path.split("?", 1)[0]
            if path == "/":
                self._reply(200, dashboard_html, "text/html; charset=utf-8")
            elif path == "/api/scenarios":
                try:
                    p = run_dir / "scenarios.json"
                    if not p.is_file():
                        content = b'{"mode":"PAPER_ONLY","scenarios":[]}'
                    else:
                        if p.stat().st_size > 500_000:
                            raise ValueError("Scenario data too large")
                        data = json.loads(p.read_text(encoding="utf-8"))
                        if (
                            not isinstance(data, dict)
                            or data.get("mode") != "PAPER_ONLY"
                            or not isinstance(data.get("scenarios"), list)
                        ):
                            raise ValueError("Invalid scenario data")
                        content = json.dumps(data, separators=(",", ":")).encode(
                            "utf-8"
                        )
                    self._reply(200, content, "application/json; charset=utf-8")
                except (OSError, ValueError, json.JSONDecodeError):
                    self._reply(
                        503, b'{"error":"scenarios_unavailable"}', "application/json"
                    )
            elif path == "/api/state":
                try:
                    data = read_state(run_dir)
                    content = json.dumps(data, separators=(",", ":")).encode("utf-8")
                    self._reply(200, content, "application/json; charset=utf-8")
                except (OSError, ValueError, json.JSONDecodeError):
                    self._reply(
                        503, b'{"error":"state_unavailable"}', "application/json"
                    )
            else:
                self._reply(404, b"Not found", "text/plain; charset=utf-8")

        def _reply(self, code: int, content: bytes, media_type: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", media_type)
            self.send_header("Content-Length", str(len(content)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header(
                "Content-Security-Policy",
                (
                    "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; "
                    "connect-src 'self'; img-src 'none'; base-uri 'none'; form-action 'none'"
                ),
            )
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, fmt: str, *args: object) -> None:
            # Avoid logging arbitrarily supplied query strings.
            pass

    return DashboardHandler


def serve_dashboard(run_dir: Path, *, port: int = 8765) -> None:
    if not 1 <= port <= 65535:
        raise ValueError("Port must be within 1..65535")
    run_dir = run_dir.resolve()
    if not run_dir.is_dir():
        raise ValueError(f"Run directory not found: {run_dir}")
    with ThreadingHTTPServer(("127.0.0.1", port), make_handler(run_dir)) as server:
        logger.info("PAPER ONLY dashboard: http://127.0.0.1:%d/", port)
        logger.info("Read-only run directory: %s", run_dir)
        server.serve_forever(poll_interval=0.25)
