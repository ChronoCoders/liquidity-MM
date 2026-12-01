"""Auditable historical JSONL replay and public read-only order book polling."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import random
from typing import Iterator

from .model import D, MarketTick, dec, parse_time


def tick_from_record(record: object) -> MarketTick:
    if not isinstance(record, dict):
        raise ValueError("Each JSONL record must be an object")
    allowed = {
        "timestamp", "symbol", "best_bid", "best_ask", "external_buy_base",
        "external_sell_base", "external_buy_high", "external_sell_low",
        "external_flow_available", "public_24h_base_volume",
    }
    unknown = set(record) - allowed
    if unknown:
        raise ValueError(f"Unknown tick fields: {sorted(unknown)}")
    return MarketTick(
        timestamp=parse_time(record["timestamp"]),
        symbol=str(record["symbol"]),
        best_bid=dec(record["best_bid"]),
        best_ask=dec(record["best_ask"]),
        external_buy_base=dec(record.get("external_buy_base", "0")),
        external_sell_base=dec(record.get("external_sell_base", "0")),
        external_buy_high=(
            dec(record["external_buy_high"]) if record.get("external_buy_high") is not None else None
        ),
        external_sell_low=(
            dec(record["external_sell_low"]) if record.get("external_sell_low") is not None else None
        ),
        external_flow_available=record.get(
            "external_flow_available",
            "external_buy_base" in record and "external_sell_base" in record,
        ),
        public_24h_base_volume=(
            dec(record["public_24h_base_volume"])
            if record.get("public_24h_base_volume") is not None else None
        ),
    )


def replay_file(path: str | Path) -> Iterator[MarketTick]:
    with Path(path).open("r", encoding="utf-8") as handle:
        for line_number, raw in enumerate(handle, 1):
            if not raw.strip():
                continue
            try:
                yield tick_from_record(json.loads(raw))
            except (ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
                raise ValueError(f"Invalid market record at line {line_number}: {exc}") from exc


def synthetic_feed(symbol: str, count: int = 100, seed: int = 17) -> Iterator[MarketTick]:
    """Test-only synthetic, independently generated order-flow events."""
    if count < 0:
        raise ValueError("count must be nonnegative")
    rng = random.Random(seed)
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    price = D("60000")
    for i in range(count):
        price += D(str(rng.randint(-25, 25)))
        bid = price - D("4")
        ask = price + D("4")
        buy_qty = D(str(rng.randint(0, 12))) / D("1000")
        sell_qty = D(str(rng.randint(0, 12))) / D("1000")
        # Bounds represent independently observed external aggressive trade prices.
        buy_high = price + D(str(rng.randint(5, 130))) if buy_qty else None
        sell_low = price - D(str(rng.randint(5, 130))) if sell_qty else None
        yield MarketTick(
            timestamp=start + timedelta(seconds=3 * i), symbol=symbol,
            best_bid=bid, best_ask=ask, external_buy_base=buy_qty,
            external_sell_base=sell_qty, external_buy_high=buy_high,
            external_sell_low=sell_low,
        )


class CcxtPublicFeed:
    """Public market data ONLY. No credentials or trading endpoints used.

    The CCXT unified trade-side field is venue-specific, so this adapter does
    not infer aggressor volume or manufacture hypothetical fills.
    """

    def __init__(self, venue: str, symbol: str, with_24h_volume: bool = False) -> None:
        try:
            import ccxt  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RuntimeError("Install optional CCXT: pip install -e '.[marketdata]'") from exc
        if venue not in ccxt.exchanges:
            raise ValueError(f"Unknown CCXT exchange: {venue}")
        exchange_cls = getattr(ccxt, venue)
        self.exchange = exchange_cls({"enableRateLimit": True})
        self.exchange.load_markets()
        if symbol not in self.exchange.markets:
            raise ValueError(f"Symbol unavailable on {venue}: {symbol}")
        self.symbol = symbol
        self.with_24h_volume = with_24h_volume
        if with_24h_volume and not self.exchange.has.get("fetchTicker"):
            raise ValueError(f"24-hour ticker statistics unsupported by {venue}")

    def poll(self) -> MarketTick:
        book = self.exchange.fetch_order_book(self.symbol, limit=5)
        bids, asks = book.get("bids") or [], book.get("asks") or []
        if not bids or not asks:
            raise ValueError("Empty public book")
        public_24h_base_volume = None
        if self.with_24h_volume:
            ticker = self.exchange.fetch_ticker(self.symbol)
            if ticker.get("baseVolume") is not None:
                public_24h_base_volume = dec(str(ticker["baseVolume"]))
        timestamp = datetime.now(timezone.utc)
        return MarketTick(
            timestamp=timestamp,
            symbol=self.symbol,
            best_bid=dec(str(bids[0][0])),
            best_ask=dec(str(asks[0][0])),
            # Public book snapshots alone cannot establish trade flow.
            external_buy_base=D("0"), external_sell_base=D("0"),
            external_flow_available=False,
            public_24h_base_volume=public_24h_base_volume,
        )

    def close(self) -> None:
        if hasattr(self.exchange, "close"):
            self.exchange.close()
