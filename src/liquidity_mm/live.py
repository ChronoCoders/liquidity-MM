"""Opt-in Kraken Spot execution with account isolation and fail-closed controls.

Live execution uses real exchange balances and orders, never PaperBroker fills.
This module has no effect on paper/replay/backtest commands.
"""

from __future__ import annotations

from collections import deque
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from decimal import Decimal
import fcntl
import hashlib
import json
import os
from pathlib import Path
import time
from collections.abc import Callable
from typing import Any, Protocol
from uuid import uuid4

from .config import Config
from .model import BookLevel, D, MarketTick, Quote, Side, dec, record_json
from .strategy import InventoryMaker


class LiveSafetyError(RuntimeError):
    """A live-mode invariant cannot be independently verified."""


def _checked_call(stage: str, operation: Any, *args: Any, **kwargs: Any) -> Any:
    """Preserve the failure stage without printing URL, credentials or response data."""
    try:
        return operation(*args, **kwargs)
    except LiveSafetyError:
        raise
    except Exception as exc:
        raise LiveSafetyError(f"{stage}: {type(exc).__name__}") from exc


class LiveVenue(Protocol):
    """Minimal, injectable exchange interface for controlled live execution."""

    def market_info(self, symbol: str) -> dict[str, Any]: ...
    def maker_fee_fraction(self, symbol: str) -> Decimal: ...
    def balance(self) -> dict[str, Any]: ...
    def open_orders(self) -> list[dict[str, Any]]: ...
    def order(self, order_id: str, symbol: str) -> dict[str, Any]: ...
    def order_book(self, symbol: str) -> dict[str, Any]: ...
    def precision(
        self, symbol: str, price: Decimal, quantity: Decimal
    ) -> tuple[Decimal, Decimal]: ...
    def place(self, symbol: str, quote: Quote, client_id: str) -> dict[str, Any]: ...
    def cancel(self, order_id: str, symbol: str) -> None: ...
    def cancel_all(self) -> None: ...
    def deadman(self, timeout_ms: int) -> None: ...
    def close(self) -> None: ...


class KrakenSpotVenue:
    """CCXT Spot adapter; credentials only from process environment."""

    def __init__(self) -> None:
        key = os.environ.get("KRAKEN_API_KEY", "")
        secret = os.environ.get("KRAKEN_API_SECRET", "")
        if not key or not secret:
            raise LiveSafetyError("KRAKEN_API_KEY and KRAKEN_API_SECRET are required")
        try:
            import ccxt
        except ImportError as exc:
            raise LiveSafetyError(
                "Install the optional marketdata dependency (ccxt)"
            ) from exc
        self.exchange = ccxt.kraken(
            {
                "apiKey": key,
                "secret": secret,
                "enableRateLimit": True,
                "timeout": 10000,
                "options": {"defaultType": "spot"},
            }
        )
        try:
            _checked_call("public_market_catalog", self.exchange.load_markets)
        except Exception as load_error:
            try:
                self.exchange.close()
            except Exception as close_error:
                raise LiveSafetyError(
                    f"{load_error}; exchange close also failed: {type(close_error).__name__}"
                ) from close_error
            raise

    def market_info(self, symbol: str) -> dict[str, Any]:
        market: dict[str, Any] = self.exchange.market(symbol)
        return market

    def maker_fee_fraction(self, symbol: str) -> Decimal:
        rate = self.exchange.fetch_trading_fee(symbol)
        if not isinstance(rate, dict) or rate.get("maker") is None:
            raise LiveSafetyError("Account-specific maker fee is unavailable")
        return dec(str(rate["maker"]))

    def balance(self) -> dict[str, Any]:
        balance: dict[str, Any] = self.exchange.fetch_balance()
        return balance

    def open_orders(self) -> list[dict[str, Any]]:
        # Unfiltered, because Kraken's dead-man's switch is account-global.
        rows: list[dict[str, Any]] = self.exchange.fetch_open_orders()
        return rows

    def order(self, order_id: str, symbol: str) -> dict[str, Any]:
        row: dict[str, Any] = self.exchange.fetch_order(order_id, symbol)
        return row

    def order_book(self, symbol: str) -> dict[str, Any]:
        book: dict[str, Any] = self.exchange.fetch_order_book(symbol, limit=100)
        return book

    def precision(
        self, symbol: str, price: Decimal, quantity: Decimal
    ) -> tuple[Decimal, Decimal]:
        return (
            dec(self.exchange.price_to_precision(symbol, str(price))),
            dec(self.exchange.amount_to_precision(symbol, str(quantity))),
        )

    def place(self, symbol: str, quote: Quote, client_id: str) -> dict[str, Any]:
        # No market orders, leverage, margin, or fallback to taker execution.
        created: dict[str, Any] = self.exchange.create_order(
            symbol,
            "limit",
            quote.side.value,
            float(quote.quantity),
            float(quote.price),
            {"postOnly": True, "timeInForce": "GTC", "clientOrderId": client_id},
        )
        return created

    def cancel(self, order_id: str, symbol: str) -> None:
        self.exchange.cancel_order(order_id, symbol)

    def cancel_all(self) -> None:
        self.exchange.cancel_all_orders()

    def deadman(self, timeout_ms: int) -> None:
        # CCXT accepts milliseconds; Kraken's raw REST endpoint accepts seconds.
        self.exchange.cancel_all_orders_after(timeout_ms)

    def close(self) -> None:
        if hasattr(self.exchange, "close"):
            self.exchange.close()


@dataclass(frozen=True)
class LiveLimits:
    order_notional_quote: Decimal
    drawdown_quote: Decimal
    cycles: int = 10
    poll_seconds: int = 10

    def validate(self, config: Config) -> None:
        if any(
            not v.is_finite() or v <= 0
            for v in (
                self.order_notional_quote,
                self.drawdown_quote,
            )
        ):
            raise LiveSafetyError("Live financial limits must be positive and finite")
        if self.order_notional_quote > config.max_order_notional:
            raise LiveSafetyError("Live order cap exceeds strategy config cap")
        if self.drawdown_quote > config.max_drawdown_quote:
            raise LiveSafetyError("Live drawdown cap exceeds strategy config cap")
        if not 1 <= self.cycles <= 500 or not 5 <= self.poll_seconds <= 20:
            raise LiveSafetyError(
                "Live cycles must be 1..500 and poll interval 5..20 seconds"
            )


class DurableAudit:
    """Append-only, fsynced action intents and acknowledgments."""

    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        self.handle = os.fdopen(fd, "w", encoding="utf-8")

    def write(self, kind: str, **values: Any) -> None:
        row = record_json(
            {
                "timestamp": datetime.now(timezone.utc),
                "event": kind,
                **values,
            }
        )
        self.handle.write(json.dumps(row, sort_keys=True) + "\n")
        self.handle.flush()
        os.fsync(self.handle.fileno())

    def close(self) -> None:
        self.handle.close()


class AccountLock:
    """Prevent concurrent application sessions using the same Kraken API identity."""

    def __init__(self, api_key: str, base: Path | None = None) -> None:
        if not api_key:
            raise LiveSafetyError("Missing API key for single-writer lock")
        folder = base or Path.home() / ".local" / "state" / "liquidity-mm"
        folder.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(folder, 0o700)
        identifier = hashlib.sha256(api_key.encode("utf-8")).hexdigest()[:24]
        fd = os.open(
            folder / f"kraken-{identifier}.lock", os.O_CREAT | os.O_RDWR, 0o600
        )
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(fd)
            raise LiveSafetyError(
                "Another live session is already running for this API key"
            ) from exc
        self.fd = fd

    def close(self) -> None:
        fcntl.flock(self.fd, fcntl.LOCK_UN)
        os.close(self.fd)


def _balances(raw: dict[str, Any], code: str) -> tuple[Decimal, Decimal]:
    entry = raw.get(code)
    if (
        isinstance(entry, dict)
        and entry.get("total") is not None
        and entry.get("free") is not None
    ):
        total_raw, free_raw = entry["total"], entry["free"]
    else:
        totals, frees = raw.get("total"), raw.get("free")
        if (
            isinstance(totals, dict)
            and isinstance(frees, dict)
            and code not in raw
            and code not in totals
            and code not in frees
        ):
            # Kraken leaves assets the account does not hold out of its balance
            # response, so an asset absent from every map is a zero balance.
            return D("0"), D("0")
        if (
            not isinstance(totals, dict)
            or not isinstance(frees, dict)
            or totals.get(code) is None
            or frees.get(code) is None
        ):
            raise LiveSafetyError(
                f"Account balance for {code} is not independently available"
            )
        total_raw, free_raw = totals[code], frees[code]
    total, free = dec(str(total_raw)), dec(str(free_raw))
    if total < 0 or free < 0 or free > total:
        raise LiveSafetyError(f"Invalid {code} account balance")
    return total, free


def _exchange_order_id(raw: dict[str, Any]) -> str:
    value = raw.get("id")
    if not isinstance(value, str) or not value or len(value) > 128:
        raise LiveSafetyError("Missing or invalid exchange order ID")
    return value


@dataclass
class LiveCounts:
    placements: int = 0
    cancellations: int = 0
    filled_base: Decimal = D("0")
    observed_cost_quote: Decimal = D("0")
    partial_fill_updates: int = 0
    ticks: int = 0
    skipped: int = 0


@dataclass
class TrackedOrder:
    order_id: str
    client_id: str
    side: Side
    price: Decimal
    amount: Decimal
    created_monotonic: float
    filled: Decimal = D("0")
    cost: Decimal = D("0")
    status: str = "open"


class LiveController:
    """Two-sided bounded live MM, with one authenticated order per side."""

    def __init__(
        self,
        config: Config,
        limits: LiveLimits,
        venue: LiveVenue,
        audit: DurableAudit,
        *,
        stop_file: Path,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        limits.validate(config)
        self.config = config
        self.limits = limits
        self.venue = venue
        self.audit = audit
        self.stop_file = stop_file
        self.clock = clock
        self.sleeper = sleeper
        self.strategy = InventoryMaker(config)
        self.applied_maker_fee_bps: Decimal | None = None
        self.orders: dict[Side, TrackedOrder] = {}
        self.known_ids: set[str] = set()
        self.action_times: deque[float] = deque()
        self.last_mid: Decimal | None = None
        self.last_book_time: float | None = None
        self.initial_equity: Decimal | None = None
        self.high_equity: Decimal | None = None
        self.max_drawdown: Decimal = D("0")
        self.counts = LiveCounts()
        self.armed = False
        self.symbol = config.symbol
        self.base_code, self.quote_code = config.symbol.split("/", 1)
        self.market: dict[str, Any] | None = None
        self.last_arm_at = 0.0

    def _rate_action(self) -> None:
        now = self.clock()
        while self.action_times and self.action_times[0] <= now - 60:
            self.action_times.popleft()
        if len(self.action_times) >= self.config.max_order_actions_per_minute:
            raise LiveSafetyError("Local order action rate limit reached")
        self.action_times.append(now)

    def _check_book(self, book: dict[str, Any]) -> MarketTick:
        before = self.clock()
        bids = book.get("bids")
        asks = book.get("asks")
        if (
            not isinstance(bids, list)
            or not isinstance(asks, list)
            or not bids
            or not asks
        ):
            raise LiveSafetyError("Missing public order book")
        exchange_time_ms = book.get("timestamp")
        if exchange_time_ms is not None:
            remote_ms = dec(str(exchange_time_ms))
            local_ms = D(str(time.time())) * D("1000")
            if remote_ms <= 0 or abs(local_ms - remote_ms) > D("15000"):
                raise LiveSafetyError("Stale or future-dated exchange book")
        if len(bids) > 500 or len(asks) > 500:
            raise LiveSafetyError("Unexpected book depth")

        def parse_level(level: Any) -> BookLevel:
            if not isinstance(level, (list, tuple)) or len(level) < 2:
                raise LiveSafetyError("Invalid book level")
            return BookLevel(dec(str(level[0])), dec(str(level[1])))

        bid_levels = tuple(parse_level(item) for item in bids)
        ask_levels = tuple(parse_level(item) for item in asks)
        tick = MarketTick(
            datetime.now(timezone.utc),
            self.symbol,
            bid_levels[0].price,
            ask_levels[0].price,
            book_bids=bid_levels,
            book_asks=ask_levels,
        )
        if self.last_mid is not None:
            if (
                abs(tick.mid / self.last_mid - D("1")) * D("10000")
                > self.config.max_tick_change_bps
            ):
                raise LiveSafetyError("Market price jump exceeds configured threshold")
        if tick.spread_bps > self.config.max_market_spread_bps:
            raise LiveSafetyError("Market spread exceeds configured threshold")
        if (
            self.last_book_time is not None
            and before - self.last_book_time > self.config.max_gap_seconds
        ):
            raise LiveSafetyError("Market sampling gap exceeds configured threshold")
        self.last_book_time = before
        self.last_mid = tick.mid
        return tick

    def _check_account(
        self, raw: dict[str, Any], mid: Decimal
    ) -> tuple[Decimal, Decimal]:
        base_total, base_free = _balances(raw, self.base_code)
        quote_total, quote_free = _balances(raw, self.quote_code)
        if base_total > self.config.max_base:
            raise LiveSafetyError("Current account base position exceeds max_base")
        equity = quote_total + base_total * mid
        if self.initial_equity is None:
            self.initial_equity = equity
        self.high_equity = (
            equity if self.high_equity is None else max(self.high_equity, equity)
        )
        self.max_drawdown = max(self.max_drawdown, self.high_equity - equity)
        if self.max_drawdown > self.limits.drawdown_quote:
            raise LiveSafetyError("Live mark-to-market drawdown cap reached")
        if base_free > base_total or quote_free > quote_total:
            raise LiveSafetyError("Inconsistent available balance")
        return base_total, quote_total

    def _reconcile(self, open_rows: list[dict[str, Any]]) -> None:
        if not isinstance(open_rows, list):
            raise LiveSafetyError("Unrecognized open order response")
        open_by_id = {_exchange_order_id(row): row for row in open_rows}
        open_ids = set(open_by_id)
        if len(open_ids) != len(open_rows):
            raise LiveSafetyError("Duplicate open order records")
        if open_ids - self.known_ids:
            raise LiveSafetyError("Unexpected foreign order in exclusive account")
        for side, tracked in list(self.orders.items()):
            # The open-order list carries full order rows; a separate query is
            # only needed for an order that has left it.
            row = open_by_id.get(tracked.order_id)
            if row is None:
                row = self.venue.order(tracked.order_id, self.symbol)
            if _exchange_order_id(row) != tracked.order_id:
                raise LiveSafetyError("Order ID changed during reconciliation")
            if row.get("side") != side.value or row.get("symbol") != self.symbol:
                raise LiveSafetyError("Order identity mismatch")
            if row.get("type") != "limit":
                raise LiveSafetyError("Unexpected non-limit order")
            if row.get("postOnly") is False:
                raise LiveSafetyError("Exchange order is not post-only")
            remote_client_id = row.get("clientOrderId")
            if remote_client_id is not None and remote_client_id != tracked.client_id:
                raise LiveSafetyError("Client order ID mismatch")
            exchange_amount = row.get("amount")
            if exchange_amount is None:
                raise LiveSafetyError("Exchange order amount unavailable")
            if (
                abs(dec(str(exchange_amount)) - tracked.amount)
                > self.strategy.config.amount_step
            ):
                raise LiveSafetyError("Unexpected exchange order amount")
            exchange_price = row.get("price")
            if exchange_price is None or dec(str(exchange_price)) != tracked.price:
                raise LiveSafetyError("Unexpected exchange limit price")
            filled_raw = row.get("filled")
            if filled_raw is None:
                raise LiveSafetyError("Order filled quantity unavailable")
            filled = dec(str(filled_raw))
            if filled < tracked.filled or filled > tracked.amount:
                raise LiveSafetyError("Non-monotonic or oversized exchange fill")
            cost = dec(str(row["cost"])) if row.get("cost") is not None else None
            if cost is not None and cost < tracked.cost:
                raise LiveSafetyError("Non-monotonic exchange cumulative cost")
            if cost is not None:
                self.counts.observed_cost_quote += cost - tracked.cost
                tracked.cost = cost
            if filled > tracked.filled:
                delta = filled - tracked.filled
                self.counts.filled_base += delta
                self.counts.partial_fill_updates += 1
                self.audit.write(
                    "exchange_fill_observed",
                    order_id=tracked.order_id,
                    side=side,
                    filled_delta=delta,
                    cumulative_filled=filled,
                    cumulative_cost_quote=cost,
                    fee_status="unverified",
                )
                tracked.filled = filled
            status = row.get("status")
            if status not in (
                "open",
                "closed",
                "canceled",
                "cancelled",
                "expired",
                "rejected",
            ):
                raise LiveSafetyError("Unknown exchange order status")
            tracked.status = status
            if status == "open" and tracked.order_id not in open_ids:
                raise LiveSafetyError("Open order omitted from global open order list")
            if status != "open" and tracked.order_id in open_ids:
                raise LiveSafetyError("Terminal order still present in open order list")
            if status != "open":
                self.audit.write(
                    "exchange_order_terminal",
                    order_id=tracked.order_id,
                    side=side,
                    status=status,
                    filled=tracked.filled,
                )
                del self.orders[side]

    def _cancel(self, cancels: dict[Side, str]) -> None:
        for side, reason in cancels.items():
            tracked = self.orders[side]
            self._rate_action()
            self.audit.write("cancel_intent", order_id=tracked.order_id, reason=reason)
            self.venue.cancel(tracked.order_id, self.symbol)
            self.audit.write("cancel_ack", order_id=tracked.order_id)
        self._reconcile(self.venue.open_orders())
        if any(side in self.orders for side in cancels):
            raise LiveSafetyError("Cancellation not confirmed; cannot replace quote")
        self.counts.cancellations += len(cancels)

    def _can_place(
        self, quote: Quote, tick: MarketTick, balance: dict[str, Any]
    ) -> bool:
        c = self.config
        if quote.price <= 0 or quote.quantity <= 0:
            return False
        if quote.quantity < getattr(self, "exchange_min_amount", D("0")):
            return False
        if quote.side is Side.BUY and quote.price >= tick.best_ask:
            return False
        if quote.side is Side.SELL and quote.price <= tick.best_bid:
            return False
        # Ex-ante economic minimum only; not a profitability guarantee.
        if self.applied_maker_fee_bps is None:
            return False
        edge_bps = (
            (
                tick.mid - quote.price
                if quote.side is Side.BUY
                else quote.price - tick.mid
            )
            / tick.mid
            * D("10000")
        )
        if edge_bps < self.applied_maker_fee_bps + c.book_min_edge_bps:
            return False
        notional = quote.price * quote.quantity
        if notional < max(
            c.min_order_notional, getattr(self, "exchange_min_cost", D("0"))
        ) or notional > min(
            c.max_order_notional,
            self.limits.order_notional_quote,
        ):
            return False
        base_total, base_free = _balances(balance, self.base_code)
        quote_total, quote_free = _balances(balance, self.quote_code)
        if quote.side is Side.BUY:
            reserved_base = sum(
                (
                    o.amount - o.filled
                    for o in self.orders.values()
                    if o.side is Side.BUY
                ),
                D("0"),
            )
            reserved_quote = sum(
                (
                    o.price * (o.amount - o.filled)
                    for o in self.orders.values()
                    if o.side is Side.BUY
                ),
                D("0"),
            )
            if base_total + reserved_base + quote.quantity > c.max_base:
                return False
            if reserved_quote + notional > quote_total * c.max_quote_usage_fraction:
                return False
            if (
                notional * (D("1") + self.applied_maker_fee_bps / D("10000"))
                > quote_free
            ):
                return False
        elif quote.quantity > base_free:
            return False
        return True

    def _make_quotes(self, tick: MarketTick, balance: dict[str, Any]) -> None:
        base_total, _ = _balances(balance, self.base_code)
        self.strategy.update_market(tick)
        desired = {q.side: q for q in self.strategy.generate(tick, base_total)}
        # No quote for a side means the old quote must be removed.
        cancels: dict[Side, str] = {}
        for side in (Side.BUY, Side.SELL):
            proposed = desired.get(side)
            old = self.orders.get(side)
            if old is None:
                continue
            if proposed is None:
                cancels[side] = "strategy_omitted_side"
                continue
            changed_bps = abs(old.price / proposed.price - D("1")) * D("10000")
            age = self.clock() - old.created_monotonic
            if (
                changed_bps >= self.config.quote_refresh_bps
                and age >= self.config.min_quote_lifetime_seconds
            ):
                cancels[side] = "reprice"
        if cancels:
            self._cancel(cancels)
            # Re-fetch balances after cancels; never assume reservation was released.
            balance = self.venue.balance()
        placeable: list[Quote] = []
        for side in (Side.BUY, Side.SELL):
            if side in self.orders or side not in desired:
                continue
            raw = desired[side]
            price, quantity = self.venue.precision(self.symbol, raw.price, raw.quantity)
            if price != raw.price or quantity != raw.quantity:
                raise LiveSafetyError("Exchange precision changed a strategy quote")
            quote = Quote(side, price, quantity)
            if not self._can_place(quote, tick, balance):
                self.counts.skipped += 1
                continue
            placeable.append(quote)
        if not placeable:
            return
        # Every new order starts under a freshly renewed server-side timer.
        self._arm()
        for quote in placeable:
            side = quote.side
            self._rate_action()
            client_id = uuid4().hex  # Kraken accepts a 32-hex short UUID client ID.
            self.audit.write(
                "create_intent",
                client_order_id=client_id,
                side=side,
                price=quote.price,
                quantity=quote.quantity,
                symbol=self.symbol,
            )
            # An ambiguous create response is fatal: account-wide cancel + deadman.
            result = self.venue.place(self.symbol, quote, client_id)
            order_id = _exchange_order_id(result)
            if order_id in self.known_ids:
                raise LiveSafetyError("Duplicate exchange order ID")
            self.known_ids.add(order_id)
            self.orders[side] = TrackedOrder(
                order_id, client_id, side, quote.price, quote.quantity, self.clock()
            )
            self.audit.write("create_ack", order_id=order_id, client_order_id=client_id)
            self.counts.placements += 1
        # Verify the exchange's actual order state. This also detects
        # unexpected taker fills or exchange-side rejections.
        self._reconcile(self.venue.open_orders())

    def preflight(self) -> dict[str, Any]:
        market = self.venue.market_info(self.symbol)
        if (
            market.get("spot") is not True
            or market.get("active") is not True
            or market.get("contract") is True
        ):
            raise LiveSafetyError("Only active Kraken spot markets are supported")
        if market.get("symbol") != self.symbol:
            raise LiveSafetyError("Market symbol identity mismatch")
        minimums = market.get("limits") or {}
        amount_min = (minimums.get("amount") or {}).get("min")
        cost_min = (minimums.get("cost") or {}).get("min")
        if amount_min is None or cost_min is None:
            raise LiveSafetyError("Exchange minimum order limits are unavailable")
        if dec(str(amount_min)) <= 0 or dec(str(cost_min)) <= 0:
            raise LiveSafetyError("Exchange order limits are invalid")
        if self.config.base_order_amount < dec(str(amount_min)):
            raise LiveSafetyError("Order amount is under exchange minimum")
        precision = market.get("precision") or {}
        if precision.get("price") is None or precision.get("amount") is None:
            raise LiveSafetyError("Exchange price or amount precision is unavailable")
        price_tick = dec(str(precision["price"]))
        amount_step = dec(str(precision["amount"]))
        if price_tick <= 0 or amount_step <= 0:
            raise LiveSafetyError("Exchange price or amount precision is invalid")
        self.exchange_min_amount = dec(str(amount_min))
        self.exchange_min_cost = dec(str(cost_min))
        fee_fraction = self.venue.maker_fee_fraction(self.symbol)
        if not D("0") <= fee_fraction <= D("0.05"):
            raise LiveSafetyError(
                "Account maker fee is missing or outside a safe bound"
            )
        self.applied_maker_fee_bps = max(
            self.config.maker_fee_bps, fee_fraction * D("10000")
        )
        self.strategy = InventoryMaker(
            replace(
                self.config,
                maker_fee_bps=self.applied_maker_fee_bps,
                price_tick=price_tick,
                amount_step=amount_step,
            )
        )
        if self.venue.open_orders():
            raise LiveSafetyError(
                "Account has existing orders; use a dedicated empty Spot account"
            )
        balance = self.venue.balance()
        tick = self._check_book(self.venue.order_book(self.symbol))
        base, quote = self._check_account(balance, tick.mid)
        self.market = market
        self.audit.write(
            "preflight_passed",
            symbol=self.symbol,
            base_total=base,
            quote_total=quote,
            mid=tick.mid,
            live_order_cap=self.limits.order_notional_quote,
            live_drawdown_cap=self.limits.drawdown_quote,
            actual_account_maker_fee_bps=fee_fraction * D("10000"),
            applied_maker_fee_bps=self.applied_maker_fee_bps,
        )
        return {
            "symbol": self.symbol,
            "base_total": str(base),
            "quote_total": str(quote),
            "mid": str(tick.mid),
            "open_orders": 0,
            "spot_verified": True,
            "account_maker_fee_bps": str(fee_fraction * D("10000")),
            "applied_maker_fee_bps": str(self.applied_maker_fee_bps),
        }

    def _arm(self) -> None:
        # The account-global Kraken timer cancels orders if this process dies.
        # Renewal must come well before expiry, or the timer may already have
        # cancelled orders that reconciliation would then treat as normal.
        if self.armed and self.clock() - self.last_arm_at >= 30:
            raise LiveSafetyError("Dead-man's-switch renewal overdue")
        self.venue.deadman(60000)
        self.armed = True
        self.last_arm_at = self.clock()
        self.audit.write("deadman_armed", timeout_ms=60000)

    def run(self) -> dict[str, Any]:
        # Preflight does not place or cancel orders and cannot be mistaken for an arm.
        self.preflight()
        failure: BaseException | None = None
        try:
            for number in range(self.limits.cycles):
                if self.stop_file.exists():
                    raise LiveSafetyError("Local STOP file detected")
                if number:
                    self.sleeper(self.limits.poll_seconds)
                if self.stop_file.exists():
                    raise LiveSafetyError("Local STOP file detected")
                self._arm()
                self._reconcile(self.venue.open_orders())
                tick = self._check_book(self.venue.order_book(self.symbol))
                account = self.venue.balance()
                base, quote = self._check_account(account, tick.mid)
                self._make_quotes(tick, account)
                self.counts.ticks += 1
                self.audit.write(
                    "tick",
                    cycle=number + 1,
                    mid=tick.mid,
                    base_total=base,
                    quote_total=quote,
                    observed_mark_equity=quote + base * tick.mid,
                    max_drawdown=self.max_drawdown,
                    open_order_ids=[o.order_id for o in self.orders.values()],
                )
        except BaseException as exc:
            failure = exc
            self.audit.write("halt", reason=type(exc).__name__)
        finally:
            # Any unrecognized state must not lead to additional order creation.
            # This is an account-global cancellation, only for dedicated accounts.
            try:
                self.audit.write("account_cancel_all_intent")
                self.venue.cancel_all()
                self.audit.write("account_cancel_all_ack")
                open_rows = self.venue.open_orders()
                if open_rows:
                    raise LiveSafetyError("Orders remain open after emergency cancel")
                self._reconcile(open_rows)
                self.audit.write("all_orders_confirmed_closed")
                # Disable timer only after proving the account is flat in open orders.
                self.venue.deadman(0)
                self.armed = False
                self.audit.write("deadman_disarmed")
            except BaseException as cleanup_error:
                self.audit.write(
                    "cleanup_unconfirmed_deadman_active",
                    reason=type(cleanup_error).__name__,
                )
                if failure is None:
                    failure = cleanup_error
        if failure is not None:
            raise LiveSafetyError(
                f"LIVE HALTED: {type(failure).__name__}; "
                "review audit and Kraken open orders immediately"
            ) from failure
        return {
            "mode": "LIVE",
            "venue": "kraken_spot",
            "symbol": self.symbol,
            "deadman_disarmed": not self.armed,
            "counts": record_json(asdict(self.counts)),
            "max_observed_drawdown_quote": str(self.max_drawdown),
            "realized_pnl_quote": None,
            "fees_quote": None,
            "applied_maker_fee_bps": str(self.applied_maker_fee_bps),
            "accounting_status": "not_reconciled_to_private_trade_ledger",
        }


def run_live(
    config: Config,
    limits: LiveLimits,
    out: Path,
    *,
    venue: LiveVenue | None = None,
    stop_file: Path | None = None,
    consent_token: str = "",
    clock: Callable[[], float] = time.monotonic,
    sleeper: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Require both process environment and per-call consent, even through Python API."""
    if (
        consent_token != "I_UNDERSTAND_LIVE_ORDERS"
        or os.environ.get("LIQUIDITY_MM_LIVE") != "YES"
    ):
        raise LiveSafetyError(
            "LIVE requires explicit environment and call-level consent"
        )
    limits.validate(config)
    if out.exists():
        raise LiveSafetyError("Live output directory must not already exist")
    if stop_file is None:
        stop_file = out / "STOP"
    key = os.environ.get("KRAKEN_API_KEY", "")
    lock = AccountLock(key)
    audit: DurableAudit | None = None
    exchange: LiveVenue | None = venue
    try:
        out.mkdir(mode=0o700, parents=True)
        os.chmod(out, 0o700)
        audit = DurableAudit(out / "live_audit.jsonl")
        if exchange is None:
            exchange = KrakenSpotVenue()
        controller = LiveController(
            config,
            limits,
            exchange,
            audit,
            stop_file=stop_file,
            clock=clock,
            sleeper=sleeper,
        )
        result = controller.run()
        (out / "live_report.json").write_text(
            json.dumps(result, sort_keys=True, indent=2) + "\n", encoding="utf-8"
        )
        return result
    finally:
        if audit is not None:
            audit.close()
        if exchange is not None:
            exchange.close()
        lock.close()


def public_check(config: Config, *, exchange: Any | None = None) -> dict[str, Any]:
    """Check Kraken public market and book endpoints without any credentials or writes."""
    owned = exchange is None
    client: Any = exchange
    if client is None:
        try:
            import ccxt
        except ImportError as exc:
            raise LiveSafetyError(
                "Install the optional marketdata dependency (ccxt)"
            ) from exc
        client = ccxt.kraken(
            {
                "enableRateLimit": True,
                "timeout": 10000,
                "options": {"defaultType": "spot"},
            }
        )
    try:
        _checked_call("public_market_catalog", client.load_markets)
        market = _checked_call("public_market_metadata", client.market, config.symbol)
        if market.get("spot") is not True or market.get("active") is not True:
            raise LiveSafetyError("Public market is not active spot")
        book = _checked_call(
            "public_order_book", client.fetch_order_book, config.symbol, limit=5
        )
        if not isinstance(book, dict) or not book.get("bids") or not book.get("asks"):
            raise LiveSafetyError("Public order book is unavailable")
        bid, ask = dec(str(book["bids"][0][0])), dec(str(book["asks"][0][0]))
        if bid <= 0 or ask <= bid:
            raise LiveSafetyError("Invalid public bid/ask")
        return {
            "mode": "PUBLIC_ONLY_CHECK",
            "symbol": config.symbol,
            "market_catalog": "ok",
            "order_book": "ok",
            "best_bid": str(bid),
            "best_ask": str(ask),
            "uses_api_credentials": False,
            "can_submit_real_orders": False,
        }
    finally:
        if owned:
            client.close()


def live_check(config: Config, *, venue: LiveVenue | None = None) -> dict[str, Any]:
    """Authenticated read-only account/spot preflight: no order or timer writes."""
    exchange = venue if venue is not None else KrakenSpotVenue()
    try:
        market = _checked_call("market_metadata", exchange.market_info, config.symbol)
        if market.get("spot") is not True or market.get("active") is not True:
            raise LiveSafetyError("Not an active spot market")
        if _checked_call("private_open_orders", exchange.open_orders):
            raise LiveSafetyError("Dedicated account must start with no open orders")
        base_code, quote_code = config.symbol.split("/", 1)
        raw = _checked_call("private_balances", exchange.balance)
        base, _ = _balances(raw, base_code)
        quote, _ = _balances(raw, quote_code)
        fee_fraction = _checked_call(
            "private_maker_fee", exchange.maker_fee_fraction, config.symbol
        )
        if not D("0") <= fee_fraction <= D("0.05"):
            raise LiveSafetyError("Invalid exchange-specific maker fee")
        return {
            "mode": "READ_ONLY_LIVE_CHECK",
            "symbol": config.symbol,
            "market_spot": True,
            "open_orders": 0,
            "base_total": str(base),
            "quote_total": str(quote),
            "account_maker_fee_bps": str(fee_fraction * D("10000")),
            "can_submit_real_orders": False,
        }
    finally:
        exchange.close()
