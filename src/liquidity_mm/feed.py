"""Auditable historical JSONL replay and public read-only order book polling."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import random
from typing import Iterator

from .model import (
    BookLevel,
    D,
    DataGap,
    ExternalTrade,
    MarketTick,
    Side,
    dec,
    parse_time,
)


def _parse_book_level(row: object) -> BookLevel:
    if isinstance(row, dict) and set(row) == {"price", "quantity"}:
        return BookLevel(dec(row["price"]), dec(row["quantity"]))
    if isinstance(row, (list, tuple)) and len(row) == 2:
        return BookLevel(dec(row[0]), dec(row[1]))
    raise ValueError("Invalid book depth row")


def tick_from_record(record: object) -> MarketTick:
    if not isinstance(record, dict):
        raise ValueError("Each JSONL record must be an object")
    allowed = {
        "timestamp",
        "symbol",
        "best_bid",
        "best_ask",
        "external_buy_base",
        "external_sell_base",
        "external_buy_high",
        "external_sell_low",
        "external_flow_available",
        "public_24h_base_volume",
        "external_trades",
        "trade_feed_status",
        "book_bids",
        "book_asks",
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
            dec(record["external_buy_high"])
            if record.get("external_buy_high") is not None
            else None
        ),
        external_sell_low=(
            dec(record["external_sell_low"])
            if record.get("external_sell_low") is not None
            else None
        ),
        external_flow_available=record.get(
            "external_flow_available",
            record.get("external_trades") is not None
            or ("external_buy_base" in record and "external_sell_base" in record),
        ),
        external_trades=(
            tuple(
                ExternalTrade(
                    trade_id=str(item["trade_id"]),
                    timestamp=parse_time(item["timestamp"]),
                    taker_side=Side(item["taker_side"]),
                    price=dec(item["price"]),
                    quantity=dec(item["quantity"]),
                )
                for item in record["external_trades"]
            )
            if record.get("external_trades") is not None
            else None
        ),
        trade_feed_status=str(record.get("trade_feed_status", "unspecified")),
        book_bids=(
            tuple(_parse_book_level(row) for row in record["book_bids"])
            if record.get("book_bids") is not None
            else None
        ),
        book_asks=(
            tuple(_parse_book_level(row) for row in record["book_asks"])
            if record.get("book_asks") is not None
            else None
        ),
        public_24h_base_volume=(
            dec(record["public_24h_base_volume"])
            if record.get("public_24h_base_volume") is not None
            else None
        ),
    )


def gap_from_record(record: dict[str, object]) -> DataGap:
    if (
        set(record) != {"record", "timestamp", "description"}
        or record["record"] != "data_error"
    ):
        raise ValueError("Invalid data gap record")
    return DataGap(parse_time(str(record["timestamp"])), str(record["description"]))


def replay_file(path: str | Path) -> Iterator[MarketTick | DataGap]:
    with Path(path).open("r", encoding="utf-8") as handle:
        for line_number, raw in enumerate(handle, 1):
            if not raw.strip():
                continue
            try:
                record = json.loads(raw)
                if isinstance(record, dict) and "record" in record:
                    yield gap_from_record(record)
                else:
                    yield tick_from_record(record)
            except (ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
                raise ValueError(
                    f"Invalid market record at line {line_number}: {exc}"
                ) from exc


def synthetic_feed(
    symbol: str, count: int = 100, seed: int = 17
) -> Iterator[MarketTick]:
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
            timestamp=start + timedelta(seconds=3 * i),
            symbol=symbol,
            best_bid=bid,
            best_ask=ask,
            external_buy_base=buy_qty,
            external_sell_base=sell_qty,
            external_buy_high=buy_high,
            external_sell_low=sell_low,
        )


class KrakenTradeCollector:
    """Cursor-safe, read-only Kraken spot REST trade ingestion.

    Uses the raw nanosecond cursor, not CCXT's millisecond unified `since`.
    A bootstrap read is NOT new flow. A saturated/corrupt batch must not be
    mistaken for complete volume and must not produce paper fills.
    """

    def __init__(
        self,
        exchange: object,
        market_id: str,
        *,
        max_pages: int = 3,
        page_size: int = 1000,
    ) -> None:
        if not 1 <= page_size <= 1000 or not 1 <= max_pages <= 10:
            raise ValueError("Trade page limits out of allowed range")
        self.exchange = exchange
        self.market_id = market_id
        self.max_pages = max_pages
        self.page_size = page_size
        self.cursor: str | None = None
        self.seen: dict[str, ExternalTrade] = {}
        self.last_page_count = 0
        self.latest_trade_time: datetime | None = None

    def _request(self, since: str | None) -> tuple[list[object], str]:
        params: dict[str, object] = {"pair": self.market_id, "count": self.page_size}
        if since is not None:
            params["since"] = since
        getter = getattr(self.exchange, "public_get_trades", None)
        if getter is None:
            getter = getattr(self.exchange, "publicGetTrades")
        response = getter(params)
        if not isinstance(response, dict) or response.get("error"):
            raise ValueError("Kraken public trade endpoint reported an error")
        result = response.get("result")
        if not isinstance(result, dict):
            raise ValueError("Invalid Kraken trade result")
        cursor = str(result.get("last", ""))
        if not cursor.isascii() or not cursor.isdecimal() or len(cursor) > 30:
            raise ValueError("Invalid Kraken nanosecond trade cursor")
        keys = [key for key in result if key != "last"]
        if len(keys) != 1 or not isinstance(result[keys[0]], list):
            raise ValueError("Kraken response must contain one market trade list")
        page = result[keys[0]]
        if len(page) > self.page_size:
            raise ValueError("Kraken returned more trades than requested")
        return page, cursor

    @staticmethod
    def _parse(raw: object) -> ExternalTrade:
        if not isinstance(raw, (list, tuple)) or len(raw) < 7:
            raise ValueError("Kraken trade has no unique execution ID")
        if (
            isinstance(raw[6], bool)
            or not str(raw[6]).isascii()
            or not str(raw[6]).isdecimal()
        ):
            raise ValueError("Invalid Kraken trade ID")
        side = {"b": Side.BUY, "s": Side.SELL}.get(raw[3])
        if side is None:
            raise ValueError("Unknown Kraken taker side")
        epoch = dec(str(raw[2]))
        if epoch < 0 or epoch > D("253402300799"):
            raise ValueError("Invalid Kraken trade timestamp")
        whole = int(epoch)
        microseconds = int((epoch - whole) * D("1000000"))
        timestamp = datetime.fromtimestamp(whole, tz=timezone.utc) + timedelta(
            microseconds=microseconds
        )
        return ExternalTrade(
            str(raw[6]), timestamp, side, dec(str(raw[0])), dec(str(raw[1]))
        )

    def checkpoint(
        self,
    ) -> tuple[str | None, dict[str, ExternalTrade], datetime | None]:
        return self.cursor, dict(self.seen), self.latest_trade_time

    def restore(
        self, state: tuple[str | None, dict[str, ExternalTrade], datetime | None]
    ) -> None:
        self.cursor, seen, self.latest_trade_time = state
        self.seen = dict(seen)

    def poll(self) -> tuple[tuple[ExternalTrade, ...], bool, str]:
        # Initial seed consumes a past history snapshot without crediting its volume.
        if self.cursor is None:
            page, next_cursor = self._request(None)
            # Seed deduplication only; do not count the historical page.
            self.seen = {t.trade_id: t for t in (self._parse(x) for x in page)}
            self.latest_trade_time = max(
                (t.timestamp for t in self.seen.values()), default=None
            )
            self.cursor = next_cursor
            self.last_page_count = 1
            return (), False, "bootstrap"

        cursor = self.cursor
        pending: dict[str, ExternalTrade] = {}
        last_timestamp: datetime | None = None
        for page_number in range(1, self.max_pages + 1):
            page, next_cursor = self._request(cursor)
            self.last_page_count = page_number
            for raw in page:
                trade = self._parse(raw)
                if last_timestamp is not None and trade.timestamp < last_timestamp:
                    raise ValueError("Non-monotonic Kraken trade batch")
                last_timestamp = trade.timestamp
                old = self.seen.get(trade.trade_id) or pending.get(trade.trade_id)
                if old is not None:
                    if old != trade:
                        raise ValueError("Conflicting records for Kraken trade ID")
                    continue
                if (
                    self.latest_trade_time is not None
                    and trade.timestamp < self.latest_trade_time
                ):
                    raise ValueError("Kraken trade time regressed across polls")
                pending[trade.trade_id] = trade
            if int(next_cursor) < int(cursor):
                raise ValueError("Regressed Kraken trade cursor")
            if len(page) < self.page_size:
                self.cursor = next_cursor
                self.seen.update(pending)
                if pending:
                    self.latest_trade_time = max(t.timestamp for t in pending.values())
                # Bounded dedup history is sufficient for typical overlapping pages.
                if len(self.seen) > 12000:
                    self.seen = dict(list(self.seen.items())[-6000:])
                return tuple(pending.values()), True, "complete"
            if int(next_cursor) == int(cursor):
                break
            cursor = next_cursor
        # An unbounded backlog or non-advancing full page is not complete flow.
        # Rebootstrap on the next poll, explicitly marking the missing interval.
        self.cursor = None
        self.seen.clear()
        self.latest_trade_time = None
        return (), False, "page_limit"


MexcTradeKey = tuple[int, str, str, Side]


class MexcTradeCollector:
    """Read-only MEXC spot REST trade ingestion (D17).

    MEXC returns the most recent trades without IDs or a cursor. A trade is
    identified by time, price, quantity and taker side. Each poll must overlap
    the previous one past its newest millisecond, or the interval is unknown.
    """

    def __init__(self, exchange: object, market_id: str) -> None:
        self.exchange = exchange
        self.market_id = market_id
        self.newest_ms: int | None = None
        self.boundary: dict[MexcTradeKey, int] = {}

    def _request(self) -> list[object]:
        response = getattr(self.exchange, "spotPublicGetTrades")(
            {"symbol": self.market_id, "limit": 1000}
        )
        if not isinstance(response, list):
            raise ValueError("Invalid MEXC trade response")
        return response

    @staticmethod
    def _key(raw: object) -> MexcTradeKey | None:
        if not isinstance(raw, dict):
            raise ValueError("Invalid MEXC trade record")
        if raw.get("isRpi") is not False:
            if raw.get("isRpi") is True:
                # Retail price improvement fills cannot reach an API quote.
                return None
            raise ValueError("Invalid MEXC RPI flag")
        sides: dict[tuple[object, object], Side] = {
            (False, "BID"): Side.BUY,
            (True, "ASK"): Side.SELL,
        }
        side = sides.get((raw.get("isBuyerMaker"), raw.get("tradeType")))
        if side is None:
            raise ValueError("Unknown or inconsistent MEXC taker side")
        ms = raw.get("time")
        if (
            isinstance(ms, bool)
            or not isinstance(ms, int)
            or not 0 <= ms <= 253402300799999
        ):
            raise ValueError("Invalid MEXC trade timestamp")
        price, quantity = dec(str(raw.get("price"))), dec(str(raw.get("qty")))
        if (
            not price.is_finite()
            or price <= 0
            or not quantity.is_finite()
            or quantity <= 0
        ):
            raise ValueError("Invalid MEXC trade price or quantity")
        return ms, str(price), str(quantity), side

    def checkpoint(self) -> tuple[int | None, dict[MexcTradeKey, int]]:
        return self.newest_ms, dict(self.boundary)

    def restore(self, state: tuple[int | None, dict[MexcTradeKey, int]]) -> None:
        self.newest_ms, boundary = state
        self.boundary = dict(boundary)

    def poll(self) -> tuple[tuple[ExternalTrade, ...], bool, str]:
        keys = [k for k in (self._key(raw) for raw in self._request()) if k is not None]
        keys.sort(key=lambda k: k[0])
        previous_ms, previous_boundary = self.newest_ms, self.boundary
        newest_ms = keys[-1][0] if keys else None
        boundary: dict[MexcTradeKey, int] = {}
        for key in keys:
            if key[0] == newest_ms:
                boundary[key] = boundary.get(key, 0) + 1
        if previous_ms is None or newest_ms is None or keys[0][0] >= previous_ms:
            # A first page seeds the overlap check. A page with no trade older
            # than the last seen millisecond may have missed trades (D17).
            # Either way this interval produces no flow.
            self.newest_ms, self.boundary = newest_ms, boundary
            return (), False, "bootstrap" if previous_ms is None else "overlap_gap"
        if newest_ms < previous_ms:
            raise ValueError("MEXC trade time regressed across polls")
        counts: dict[MexcTradeKey, int] = {}
        trades: list[ExternalTrade] = []
        for key in keys:
            ms, price, quantity, side = key
            if ms < previous_ms:
                continue
            counts[key] = counts.get(key, 0) + 1
            index = counts[key]
            if ms == previous_ms and index <= previous_boundary.get(key, 0):
                continue
            timestamp = datetime.fromtimestamp(ms // 1000, tz=timezone.utc) + timedelta(
                milliseconds=ms % 1000
            )
            trades.append(
                ExternalTrade(
                    f"{ms}:{price}:{quantity}:{side.value}:{index}",
                    timestamp,
                    side,
                    D(price),
                    D(quantity),
                )
            )
        for key, seen in previous_boundary.items():
            if counts.get(key, 0) < seen:
                raise ValueError("MEXC trade disappeared from an overlapping page")
        self.newest_ms, self.boundary = newest_ms, boundary
        return tuple(trades), True, "complete"


class CcxtPublicFeed:
    """Public market data ONLY. No credentials or trading endpoints used.

    Optional trade ingestion: Kraken with its native nanosecond cursor, MEXC
    with the overlap check of D17. No private or order endpoints are used.
    """

    def __init__(
        self,
        venue: str,
        symbol: str,
        with_24h_volume: bool = False,
        with_trades: bool = False,
        max_trade_pages: int = 3,
        book_depth_levels: int = 5,
    ) -> None:
        try:
            import ccxt
        except ImportError as exc:
            raise RuntimeError(
                "Install optional CCXT: pip install -e '.[marketdata]'"
            ) from exc
        if venue not in ccxt.exchanges:
            raise ValueError(f"Unknown CCXT exchange: {venue}")
        exchange_cls = getattr(ccxt, venue)
        self.exchange = exchange_cls({"enableRateLimit": True})
        self.exchange.load_markets()
        if symbol not in self.exchange.markets:
            raise ValueError(f"Symbol unavailable on {venue}: {symbol}")
        self.symbol = symbol
        self.with_24h_volume = with_24h_volume
        self.with_trades = with_trades
        if book_depth_levels not in (5, 10, 25, 100, 500):
            raise ValueError("book_depth_levels must be 5, 10, 25, 100, or 500")
        self.book_depth_levels = book_depth_levels
        if with_trades and venue not in ("kraken", "mexc"):
            raise ValueError("Public trade parsers support kraken and mexc only")
        market_id = self.exchange.market(symbol)["id"]
        self.trade_collector: KrakenTradeCollector | MexcTradeCollector | None = None
        if with_trades and venue == "kraken":
            self.trade_collector = KrakenTradeCollector(
                self.exchange, market_id, max_pages=max_trade_pages
            )
        elif with_trades:
            self.trade_collector = MexcTradeCollector(self.exchange, market_id)
        if with_24h_volume and not self.exchange.has.get("fetchTicker"):
            raise ValueError(f"24-hour ticker statistics unsupported by {venue}")

    def poll(self) -> MarketTick:
        book = self.exchange.fetch_order_book(
            self.symbol, limit=getattr(self, "book_depth_levels", 5)
        )
        bids, asks = book.get("bids") or [], book.get("asks") or []
        if not bids or not asks:
            raise ValueError("Empty public book")
        book_bids = tuple(BookLevel(dec(str(row[0])), dec(str(row[1]))) for row in bids)
        book_asks = tuple(BookLevel(dec(str(row[0])), dec(str(row[1]))) for row in asks)
        public_24h_base_volume = None
        if self.with_24h_volume:
            ticker = self.exchange.fetch_ticker(self.symbol)
            if ticker.get("baseVolume") is not None:
                public_24h_base_volume = dec(str(ticker["baseVolume"]))
        collector = getattr(self, "trade_collector", None)
        if collector is None:
            return self._tick(
                book_bids,
                book_asks,
                public_24h_base_volume,
                None,
                False,
                "not_requested",
            )
        # The cursor advances inside the trade poll. If the tick built from
        # those trades is rejected, rewind it, so the next poll fetches them again.
        state = collector.checkpoint()
        trades, flow_available, status = collector.poll()
        try:
            return self._tick(
                book_bids,
                book_asks,
                public_24h_base_volume,
                trades,
                flow_available,
                status,
            )
        except Exception:
            collector.restore(state)
            raise

    def _tick(
        self,
        book_bids: tuple[BookLevel, ...],
        book_asks: tuple[BookLevel, ...],
        public_24h_base_volume: Decimal | None,
        trades: tuple[ExternalTrade, ...] | None,
        flow_available: bool,
        status: str,
    ) -> MarketTick:
        timestamp = datetime.now(timezone.utc)
        # Aggregate only the validated, uniquely identified public executions.
        buys = tuple(t for t in (trades or ()) if t.taker_side is Side.BUY)
        sells = tuple(t for t in (trades or ()) if t.taker_side is Side.SELL)
        return MarketTick(
            timestamp=timestamp,
            symbol=self.symbol,
            best_bid=book_bids[0].price,
            best_ask=book_asks[0].price,
            external_buy_base=sum((t.quantity for t in buys), D("0")),
            external_sell_base=sum((t.quantity for t in sells), D("0")),
            external_buy_high=max((t.price for t in buys), default=None),
            external_sell_low=min((t.price for t in sells), default=None),
            external_flow_available=flow_available,
            public_24h_base_volume=public_24h_base_volume,
            external_trades=trades,
            trade_feed_status=status,
            book_bids=book_bids,
            book_asks=book_asks,
        )

    def close(self) -> None:
        if hasattr(self.exchange, "close"):
            self.exchange.close()
