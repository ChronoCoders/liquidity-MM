"""Event-driven paper engine with cancel-on-risk, action budget and audit log."""

from __future__ import annotations

from collections import Counter, deque
from datetime import datetime, timedelta
from decimal import Decimal
from statistics import median
from typing import Any

from .broker import PaperBroker
from .config import Config
from .model import D, MarketTick, Quote, Side, record_json
from .strategy import InventoryMaker
from .volume import VolumeTracker
from .performance import PerformanceRecorder


class MakerEngine:
    def __init__(
        self,
        config: Config,
        *,
        require_verified_flow: bool = False,
        queue_model: bool = False,
        trace_queue: bool = False,
    ) -> None:
        self.config = config
        self.require_verified_flow = require_verified_flow
        if queue_model and not require_verified_flow:
            raise ValueError("Queue model requires verified public executions")
        if config.book_aware_enabled and not queue_model:
            raise ValueError("Book-aware pricing requires verified queue/depth mode")
        self.queue_model = queue_model
        self.last_trade_feed_status = "unspecified"
        self.broker = PaperBroker(
            config, queue_model=queue_model, trace_queue=trace_queue
        )
        self.strategy = InventoryMaker(config)
        self.volume = VolumeTracker()
        self.performance = PerformanceRecorder(config)
        self.previous_tick: MarketTick | None = None
        self.start_equity: Decimal | None = None
        self.high_water_equity: Decimal | None = None
        self.max_drawdown_observed = D("0")
        self.halt_reason: str | None = None
        self.events: list[dict[str, Any]] = []
        self.action_times: deque[datetime] = deque()
        self.processed_ticks = 0
        self.last_public_24h_base_volume: Decimal | None = None
        self.skipped_quotes = 0
        self.cancel_reasons: Counter[str] = Counter()
        self.reprice_order_lifetimes_seconds: list[float] = []
        self.order_mid_distances_bps: list[Decimal] = []
        self._consecutive_errors = 0
        self._recent_trade_ids: set[str] = set()
        self._recent_trade_queue: deque[str] = deque()
        self._most_recent_trade_time: datetime | None = None

    def _event(self, when: datetime, event: str, **details: Any) -> None:
        self.events.append(record_json({"timestamp": when, "event": event, **details}))

    def _record_action(self, now: datetime) -> bool:
        while self.action_times and self.action_times[0] <= now - timedelta(seconds=60):
            self.action_times.popleft()
        if len(self.action_times) >= self.config.max_order_actions_per_minute:
            return False
        self.action_times.append(now)
        return True

    def halt(self, now: datetime, reason: str) -> None:
        if self.halt_reason is not None:
            return
        self.halt_reason = reason
        cancelled = self.broker.cancel_all(
            when=now, reason=f"halt:{reason}"
        )  # Bypass action budget.
        self.cancel_reasons[f"halt:{reason}"] += cancelled
        self._event(now, "halt", reason=reason, cancelled=cancelled)

    def _check_tick(self, tick: MarketTick) -> str | None:
        if tick.symbol != self.config.symbol:
            return "unexpected_symbol"
        if self.previous_tick is not None:
            delta_seconds = (
                tick.timestamp - self.previous_tick.timestamp
            ).total_seconds()
            if delta_seconds <= 0:
                return "non_monotonic_timestamp"
            if delta_seconds > self.config.max_gap_seconds:
                return "market_data_gap"
            change_bps = abs(tick.mid / self.previous_tick.mid - 1) * D("10000")
            if change_bps > self.config.max_tick_change_bps:
                return "excessive_price_change"
        return None

    def _refresh(self, quote: Quote, tick: MarketTick) -> None:
        current = self.broker.get(quote.side)
        if current is not None:
            age = (tick.timestamp - current.created_at).total_seconds()
            diff_bps = abs(current.price / quote.price - 1) * D("10000")
            # Relative quantity target is only checked for forced inventory control.
            forced_reduce = (
                quote.side is Side.BUY
                and self.broker.base_balance + self.broker.pending_buys()
                > self.config.max_base
            )
            if age < self.config.min_quote_lifetime_seconds or (
                diff_bps < self.config.quote_refresh_bps and not forced_reduce
            ):
                return
            if not self._record_action(tick.timestamp):
                self.skipped_quotes += 1
                return
            cancel_reason = "inventory_limit" if forced_reduce else "reprice"
            self.broker.cancel(
                current.order_id, when=tick.timestamp, reason=cancel_reason
            )
            if cancel_reason == "reprice":
                self.reprice_order_lifetimes_seconds.append(age)
            self.cancel_reasons[cancel_reason] += 1
            self._event(
                tick.timestamp,
                "cancel",
                order_id=current.order_id,
                reason=cancel_reason,
                age_seconds=age,
                price_change_bps=diff_bps,
            )
        if not self._record_action(tick.timestamp):
            self.skipped_quotes += 1
            return
        order = self.broker.place(quote, tick)
        if order is None:
            # Failed preflight does not represent an exchange API action.
            self.action_times.pop()
            self.skipped_quotes += 1
            return
        self.order_mid_distances_bps.append(
            abs(order.price / tick.mid - 1) * D("10000")
        )
        selection = self.strategy.last_book_choices.get(order.side)
        self._event(
            tick.timestamp,
            "place",
            order_id=order.order_id,
            side=order.side,
            price=order.price,
            quantity=order.quantity,
            post_only=True,
            simulated=True,
            queue_status=order.queue_status,
            queue_ahead_base=order.queue_ahead_base,
            **(
                {
                    "book_aware_baseline_price": selection.baseline_price,
                    "book_aware_estimated_ahead_base": selection.estimated_ahead_base,
                    "book_aware_candidates": selection.candidate_count,
                    "book_aware_edge_bps": selection.edge_bps,
                    "book_aware_queue_penalty_bps": selection.queue_penalty_bps,
                }
                if selection is not None
                else {}
            ),
        )

    def on_tick(self, tick: MarketTick) -> None:
        if self.halt_reason is not None:
            return
        reason = self._check_tick(tick)
        if reason:
            self.halt(tick.timestamp, reason)
            return
        if tick.external_trades is not None:
            for trade in tick.external_trades:
                if trade.trade_id in self._recent_trade_ids:
                    self.halt(tick.timestamp, "duplicate_public_trade_id")
                    return
                if (
                    self._most_recent_trade_time is not None
                    and trade.timestamp < self._most_recent_trade_time
                ):
                    self.halt(tick.timestamp, "non_monotonic_public_trade_time")
                    return
            for trade in tick.external_trades:
                self._most_recent_trade_time = trade.timestamp
                self._recent_trade_ids.add(trade.trade_id)
                self._recent_trade_queue.append(trade.trade_id)
                if len(self._recent_trade_queue) > 20000:
                    self._recent_trade_ids.discard(self._recent_trade_queue.popleft())
        self.processed_ticks += 1
        self.volume.add_market_tick(tick)
        self.last_public_24h_base_volume = tick.public_24h_base_volume
        self.last_trade_feed_status = tick.trade_feed_status
        equity_before = self.broker.equity(tick.mid)
        if self.start_equity is None:
            self.start_equity = equity_before
            self.high_water_equity = equity_before
        if self.high_water_equity is not None:
            self.high_water_equity = max(self.high_water_equity, equity_before)
        if self.high_water_equity is not None:
            self.max_drawdown_observed = max(
                self.max_drawdown_observed, self.high_water_equity - equity_before
            )
        if self.max_drawdown_observed > self.config.max_drawdown_quote:
            self.previous_tick = tick
            self.halt(tick.timestamp, "max_drawdown")
            self.performance.observe(tick, self.broker)
            return
        if self.queue_model and (
            tick.external_trades is None or tick.trade_feed_status != "complete"
        ):
            count = self.broker.cancel_all(
                when=tick.timestamp, reason="trade_flow_not_verified"
            )
            self.cancel_reasons["trade_flow_not_verified"] += count
            self._event(
                tick.timestamp,
                "pause",
                reason="trade_flow_not_verified",
                cancelled=count,
                status=tick.trade_feed_status,
            )
            self.previous_tick = tick
            self.strategy.update_market(tick)
            self.performance.observe(tick, self.broker)
            return
        if self.queue_model and (tick.book_bids is None or tick.book_asks is None):
            count = self.broker.cancel_all(
                when=tick.timestamp, reason="book_depth_unavailable"
            )
            self.cancel_reasons["book_depth_unavailable"] += count
            self._event(
                tick.timestamp,
                "pause",
                reason="book_depth_unavailable",
                cancelled=count,
            )
            self.previous_tick = tick
            self.strategy.update_market(tick)
            self.performance.observe(tick, self.broker)
            return
        if self.require_verified_flow and not tick.external_flow_available:
            count = self.broker.cancel_all(
                when=tick.timestamp, reason="trade_flow_unavailable"
            )
            self.cancel_reasons["trade_flow_unavailable"] += count
            self._event(
                tick.timestamp,
                "pause",
                reason="trade_flow_unavailable",
                status=tick.trade_feed_status,
                cancelled=count,
            )
            self.previous_tick = tick
            self.strategy.update_market(tick)
            self.performance.observe(tick, self.broker)
            return
        invalidated = self.broker.cancel_non_post_only(tick)
        self.cancel_reasons["crossing_book"] += len(invalidated)
        for order_id in invalidated:
            self._event(
                tick.timestamp, "cancel", order_id=order_id, reason="crossing_book"
            )
        if tick.spread_bps > self.config.max_market_spread_bps:
            count = self.broker.cancel_all(
                when=tick.timestamp, reason="market_spread_too_wide"
            )
            self.cancel_reasons["market_spread_too_wide"] += count
            self._event(
                tick.timestamp,
                "pause",
                reason="market_spread_too_wide",
                cancelled=count,
            )
            self.previous_tick = tick
            self.strategy.update_market(tick)
            self.performance.observe(tick, self.broker)
            return
        fills = self.broker.process_external_flow(tick)
        self.volume.record_fills(fills)
        for fill in fills:
            self._event(
                fill.timestamp,
                "paper_fill",
                order_id=fill.order_id,
                side=fill.side,
                price=fill.price,
                quantity=fill.quantity,
                fee_quote=fill.fee_quote,
            )
        equity_after = self.broker.equity(tick.mid)
        if self.high_water_equity is not None:
            self.high_water_equity = max(self.high_water_equity, equity_after)
            self.max_drawdown_observed = max(
                self.max_drawdown_observed, self.high_water_equity - equity_after
            )
            if self.max_drawdown_observed > self.config.max_drawdown_quote:
                self.previous_tick = tick
                self.halt(tick.timestamp, "max_drawdown")
                self.performance.observe(tick, self.broker)
                return
        self.strategy.update_market(tick)
        quotes = self.strategy.generate(tick, self.broker.base_balance)
        if self.config.book_aware_enabled:
            safe_sides = {quote.side for quote in quotes}
            for side in (Side.BUY, Side.SELL):
                old = self.broker.get(side)
                if old is not None and side not in safe_sides:
                    self.broker.cancel(
                        old.order_id,
                        when=tick.timestamp,
                        reason="book_aware_no_safe_quote",
                    )
                    self.cancel_reasons["book_aware_no_safe_quote"] += 1
                    self._event(
                        tick.timestamp,
                        "cancel",
                        order_id=old.order_id,
                        reason="book_aware_no_safe_quote",
                    )
        for quote in quotes:
            self._refresh(quote, tick)
        self.previous_tick = tick
        self.performance.observe(tick, self.broker)

    def on_data_error(self, now: datetime, description: str) -> None:
        """Adapter errors are visible and eventually fail closed."""
        self._consecutive_errors += 1
        self.last_trade_feed_status = "error"
        self.volume.mark_missing(now)
        self._event(
            now, "data_error", description=description, count=self._consecutive_errors
        )
        if self.require_verified_flow:
            cancelled = self.broker.cancel_all(when=now, reason="trade_feed_error")
            self.cancel_reasons["trade_feed_error"] += cancelled
            self._event(now, "pause", reason="trade_feed_error", cancelled=cancelled)
        if self._consecutive_errors >= self.config.max_consecutive_errors:
            self.halt(now, "repeated_data_errors")

    def on_data_recovered(self) -> None:
        self._consecutive_errors = 0

    def close(self, now: datetime | None = None) -> None:
        if now is None:
            now = (
                self.previous_tick.timestamp
                if self.previous_tick
                else datetime.now().astimezone()
            )
        count = self.broker.cancel_all(when=now, reason="shutdown")
        self.cancel_reasons["shutdown"] += count
        self._event(now, "shutdown", cancelled=count)

    def report(self) -> dict[str, Any]:
        mid = self.previous_tick.mid if self.previous_tick else D("0")
        equity = self.broker.equity(mid)
        volume = self.volume.summary()
        return record_json(
            {
                **self.performance.summary(),
                "mode": "PAPER_ONLY",
                "symbol": self.config.symbol,
                "strategy_name": "inventory_book_aware_passive_mm"
                if self.config.book_aware_enabled
                else "inventory_passive_mm",
                "book_aware_pricing": {
                    "enabled": self.config.book_aware_enabled,
                    "decisions": self.strategy.book_aware_decisions,
                    "improved_quotes": self.strategy.book_aware_improvements,
                    "skipped_sides": self.strategy.book_aware_skipped_sides,
                    "model": "sampled_visible_queue_penalty_not_execution_priority",
                },
                "ticks": self.processed_ticks,
                "halt_reason": self.halt_reason,
                "starting_equity_quote": self.start_equity,
                "ending_equity_quote": equity if self.previous_tick else None,
                "mark_to_market_pnl_quote": equity - self.start_equity
                if self.start_equity is not None
                else None,
                "max_equity_drawdown_quote": (
                    self.max_drawdown_observed
                    if self.high_water_equity is not None
                    else None
                ),
                "base_balance": self.broker.base_balance,
                "quote_balance": self.broker.quote_balance,
                "paper_fills_count": len(self.broker.fills),
                "paper_filled_base": volume.paper_filled_base,
                "paper_filled_quote": volume.paper_filled_quote,
                "public_reported_24h_base_volume": self.last_public_24h_base_volume,
                "trade_feed_status": self.last_trade_feed_status,
                "verified_trade_flow_required": self.require_verified_flow,
                "rolling_5m_observed_external_base": volume.external_base_total,
                "rolling_5m_observed_external_buy_base": volume.external_buy_base,
                "rolling_5m_observed_external_sell_base": volume.external_sell_base,
                "rolling_5m_public_trade_event_count": volume.external_trade_events,
                "rolling_5m_observed_public_trade_quote_notional": (
                    volume.observed_public_trade_quote_notional
                ),
                "public_reported_24h_base_volume_is_rolling": True,
                "rolling_5m_flow_data_coverage": volume.coverage,
                "rolling_5m_flow_available_ticks": volume.market_flow_available_ticks,
                "rolling_5m_flow_missing_ticks": volume.market_flow_missing_ticks,
                "rolling_5m_external_buy_base": (
                    volume.external_buy_base if volume.coverage == "complete" else None
                ),
                "rolling_5m_external_sell_base": (
                    volume.external_sell_base if volume.coverage == "complete" else None
                ),
                "rolling_5m_external_base": (
                    volume.external_base_total
                    if volume.coverage == "complete"
                    else None
                ),
                "rolling_5m_external_quote_estimate": (
                    volume.external_quote_estimate
                    if volume.coverage == "complete"
                    else None
                ),
                "cancel_reason_counts": dict(self.cancel_reasons),
                "execution_diagnostics": dict(self.broker.execution_diagnostics),
                "verified_public_trade_price_contact_volume_base": (
                    self.broker.price_contact_volume_base
                ),
                "price_miss_distance_bps_median": (
                    median(self.broker.price_miss_distances_bps)
                    if self.broker.price_miss_distances_bps
                    else None
                ),
                "quote_mid_distance_bps_median": (
                    median(self.order_mid_distances_bps)
                    if self.order_mid_distances_bps
                    else None
                ),
                "reprice_lifetime_median_seconds": (
                    median(self.reprice_order_lifetimes_seconds)
                    if self.reprice_order_lifetimes_seconds
                    else None
                ),
                "reprice_lifetime_samples": len(self.reprice_order_lifetimes_seconds),
                "queue_model_enabled": self.queue_model,
                "queue_model_description": (
                    "Visible same/better price depth ahead at placement; prints at better "
                    "prices deplete better depth, a print at the quote clears better depth, "
                    "a print through the quote clears the level; not a proven queue position"
                    if self.queue_model
                    else "disabled"
                ),
                "queue_consumed_base": self.broker.queue_consumed_base,
                "queue_blocked_trade_events": self.broker.queue_blocked_events,
                "queue_unknown_placements": self.broker.queue_unknown_placements,
                "last_book_bid_total_base": (
                    sum(
                        (level.quantity for level in self.previous_tick.book_bids),
                        D("0"),
                    )
                    if self.previous_tick and self.previous_tick.book_bids
                    else None
                ),
                "last_book_ask_total_base": (
                    sum(
                        (level.quantity for level in self.previous_tick.book_asks),
                        D("0"),
                    )
                    if self.previous_tick and self.previous_tick.book_asks
                    else None
                ),
                "last_book_bid_levels": (
                    len(self.previous_tick.book_bids)
                    if self.previous_tick and self.previous_tick.book_bids
                    else 0
                ),
                "last_book_ask_levels": (
                    len(self.previous_tick.book_asks)
                    if self.previous_tick and self.previous_tick.book_asks
                    else 0
                ),
                "placements": self.broker.placements,
                "cancellations": self.broker.cancels,
                "skipped_quotes": self.skipped_quotes,
                "open_orders": len(self.broker.orders),
                "fill_model": (
                    "Visible depth-ahead depletion plus timestamp-gated public trades; hypothetical"
                    if self.queue_model
                    else "Timestamp-gated hypothetical trade participation; aggregate legacy replay"
                ),
                "exchange_reported_volume_includes_paper_fills": False,
            }
        )
