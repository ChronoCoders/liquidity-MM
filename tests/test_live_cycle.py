"""Live cycle call budget, dead-man renewal, exchange precision and fee floor."""

import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from liquidity_mm.config import Config
from liquidity_mm.live import (
    DurableAudit,
    LiveController,
    LiveLimits,
    LiveSafetyError,
    _balances,
)
from liquidity_mm.model import D

from test_live import FakeClock, FakeVenue

DEEP_BOOK = {
    "bids": [[str(60000 - i), "0.05"] for i in range(400)],
    "asks": [[str(60001 + i), "0.05"] for i in range(400)],
}


class CountingVenue(FakeVenue):
    """Records every venue call, so call budgets and ordering are observable."""

    def __init__(self) -> None:
        super().__init__()
        self.balance_hook = None

    def open_orders(self):
        self.calls.append(("open_orders",))
        return super().open_orders()

    def order(self, order_id, symbol):
        self.calls.append(("order", order_id))
        return super().order(order_id, symbol)

    def balance(self):
        self.calls.append(("balance",))
        if self.balance_hook is not None:
            self.balance_hook()
        return super().balance()

    def order_book(self, symbol):
        self.calls.append(("order_book",))
        return super().order_book(symbol)


class LiveCycleTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.config = replace(
            Config(),
            base_order_amount=D("0.001"),
            initial_base=D("0.005"),
            target_base=D("0.005"),
            max_base=D("0.02"),
            quote_refresh_bps=D("2"),
            half_spread_bps=D("24"),
        )
        self.venue = CountingVenue()
        self.clock = FakeClock()
        self.audit = DurableAudit(self.root / "audit.jsonl")
        self.addCleanup(self.audit.close)

    def run_cycles(self, cycles: int) -> dict:
        controller = LiveController(
            self.config,
            LiveLimits(D("100"), D("15"), cycles, 10),
            self.venue,
            self.audit,
            stop_file=self.root / "STOP",
            clock=self.clock,
            sleeper=self.clock.sleep,
        )
        return controller.run()

    def events(self) -> list[dict]:
        return [
            json.loads(line)
            for line in (self.root / "audit.jsonl").read_text().splitlines()
        ]

    def names(self) -> list[str]:
        return [call[0] for call in self.venue.calls]

    def test_open_orders_rows_replace_per_order_queries(self) -> None:
        self.run_cycles(3)
        self.assertEqual(sum(c == "place" for c in self.names()), 2)
        # Resting orders appear in the open-order list; only cleanup, after
        # cancel_all removes them from it, needs per-order queries.
        before_cleanup = self.names()[: self.names().index("cancel_all")]
        self.assertNotIn("order", before_cleanup)

    def test_order_missing_from_open_list_is_queried(self) -> None:
        def fill_first_order_then_sleep(seconds: float) -> None:
            self.venue.orders["order-1"]["status"] = "closed"
            self.venue.orders["order-1"]["filled"] = self.venue.orders["order-1"][
                "amount"
            ]
            self.clock.sleep(seconds)

        controller = LiveController(
            self.config,
            LiveLimits(D("100"), D("15"), 2, 10),
            self.venue,
            self.audit,
            stop_file=self.root / "STOP",
            clock=self.clock,
            sleeper=fill_first_order_then_sleep,
        )
        controller.run()
        before_cleanup = self.venue.calls[: self.names().index("cancel_all")]
        self.assertIn(("order", "order-1"), before_cleanup)
        self.assertNotIn(("order", "order-2"), before_cleanup)
        self.assertTrue(
            any(e["event"] == "exchange_order_terminal" for e in self.events())
        )

    def test_two_cancels_share_one_reconciliation(self) -> None:
        def move_book() -> None:
            if sum(c == "balance" for c in self.names()) == 2:
                self.venue.book = {
                    "bids": [["60100", "0.2"], ["60099", "0.2"]],
                    "asks": [["60101", "0.2"], ["60102", "0.2"]],
                }

        self.venue.balance_hook = move_book
        result = self.run_cycles(2)
        self.assertEqual(result["counts"]["cancellations"], 2)
        names = self.names()
        cancels = [i for i, n in enumerate(names) if n == "cancel"]
        self.assertEqual(len(cancels), 2)
        self.assertEqual(cancels[1], cancels[0] + 1)
        self.assertEqual(names[cancels[1] + 1], "open_orders")

    def test_deadman_renewed_immediately_before_first_place_each_cycle(self) -> None:
        def move_book() -> None:
            if sum(c == "balance" for c in self.names()) == 2:
                self.venue.book = {
                    "bids": [["60100", "0.2"], ["60099", "0.2"]],
                    "asks": [["60101", "0.2"], ["60102", "0.2"]],
                }

        self.venue.balance_hook = move_book
        self.run_cycles(2)
        names = self.names()
        firsts = [
            i
            for i, n in enumerate(names)
            if n == "place" and (i == 0 or names[i - 1] != "place")
        ]
        self.assertEqual(len(firsts), 2)
        for index in firsts:
            self.assertEqual(self.venue.calls[index - 1], ("deadman", 60000))

    def test_no_placement_means_no_extra_renewal(self) -> None:
        self.venue.balances = {
            "BTC": {"total": "0", "free": "0"},
            "USDT": {"total": "1", "free": "1"},
        }
        self.run_cycles(3)
        self.assertNotIn("place", self.names())
        renewals = [c for c in self.venue.calls if c == ("deadman", 60000)]
        self.assertEqual(len(renewals), 3)

    def test_overdue_renewal_before_placement_halts_without_orders(self) -> None:
        def slow_exchange() -> None:
            self.clock.now += 31

        self.venue.balance_hook = slow_exchange
        with self.assertRaises(LiveSafetyError):
            self.run_cycles(1)
        self.assertNotIn("place", self.names())
        self.assertIn("cancel_all", self.names())
        self.assertEqual(self.events()[-1]["event"], "deadman_disarmed")

    def test_overdue_renewal_at_cycle_start_halts(self) -> None:
        controller = LiveController(
            self.config,
            LiveLimits(D("100"), D("15"), 2, 10),
            self.venue,
            self.audit,
            stop_file=self.root / "STOP",
            clock=self.clock,
            sleeper=lambda seconds: setattr(self.clock, "now", self.clock.now + 30),
        )
        with self.assertRaises(LiveSafetyError) as raised:
            controller.run()
        self.assertIn("renewal overdue", str(raised.exception.__cause__))
        self.assertEqual(sum(c == "place" for c in self.names()), 2)

    def test_exchange_precision_change_halts_before_create(self) -> None:
        self.venue.precision = lambda symbol, price, quantity: (
            price + D("0.01"),
            quantity,
        )
        with self.assertRaises(LiveSafetyError) as raised:
            self.run_cycles(1)
        self.assertIn("precision changed", str(raised.exception.__cause__))
        self.assertNotIn("place", self.names())

    def test_exchange_tick_drives_strategy_prices(self) -> None:
        market = self.venue.market_info("BTC/USDT")
        market["precision"] = {"price": 10, "amount": 0.00001}
        self.venue.market_info = lambda symbol: market
        self.venue.book = DEEP_BOOK
        self.run_cycles(1)
        prices = [D(c[3]) for c in self.venue.calls if c[0] == "place"]
        self.assertEqual(len(prices), 2)
        self.assertTrue(all(price % 10 == 0 for price in prices))

    def test_missing_or_invalid_exchange_precision_stops_preflight(self) -> None:
        for precision in (
            {},
            {"price": 0.01},
            {"amount": 0.00001},
            {"price": 0, "amount": 0.00001},
            {"price": 0.01, "amount": 0},
        ):
            venue = CountingVenue()
            market = venue.market_info("BTC/USDT")
            market["precision"] = precision
            venue.market_info = lambda symbol, m=market: m
            controller = LiveController(
                self.config,
                LiveLimits(D("100"), D("15"), 1, 10),
                venue,
                self.audit,
                stop_file=self.root / "STOP",
                clock=self.clock,
                sleeper=self.clock.sleep,
            )
            with self.assertRaises(LiveSafetyError, msg=str(precision)):
                controller.run()
            self.assertNotIn(("deadman", 60000), venue.calls)

    def test_high_account_fee_still_places_quotes_beyond_fee_floor(self) -> None:
        self.venue.maker_fee_fraction = lambda symbol: D("0.0040")
        self.venue.book = DEEP_BOOK
        self.config = replace(self.config, max_quote_usage_fraction=D("1"))
        result = self.run_cycles(1)
        self.assertEqual(result["counts"]["placements"], 2)
        mid = D("60000.5")
        floor_bps = D("40") + self.config.book_min_edge_bps
        for call in self.venue.calls:
            if call[0] == "place":
                edge = abs(D(call[3]) - mid) / mid * D("10000")
                self.assertGreaterEqual(edge, floor_bps)

    def test_book_aware_keeps_baseline_beyond_shallow_book(self) -> None:
        self.config = replace(self.config, book_aware_enabled=True)
        result = self.run_cycles(1)
        self.assertEqual(result["counts"]["placements"], 2)

    def test_funds_check_uses_applied_account_fee(self) -> None:
        self.venue.maker_fee_fraction = lambda symbol: D("0.0040")
        self.venue.book = DEEP_BOOK
        self.config = replace(
            self.config, max_quote_usage_fraction=D("1"), base_order_amount=D("0.001")
        )
        self.venue.balances = {
            "BTC": {"total": "0", "free": "0"},
            "USDT": {"total": "60", "free": "59.9"},
        }
        self.run_cycles(1)
        # The bid notional is about 59.7; with the configured 2 bps it fits in
        # 59.9 free, with the account's 40 bps it does not.
        self.assertNotIn("place", self.names())


class BalanceParsingTests(unittest.TestCase):
    def test_nested_entry_is_used(self) -> None:
        raw = {"BTC": {"total": "0.5", "free": "0.2"}}
        self.assertEqual(_balances(raw, "BTC"), (D("0.5"), D("0.2")))

    def test_flat_totals_are_the_fallback(self) -> None:
        raw = {"total": {"BTC": "0.5"}, "free": {"BTC": "0.4"}}
        self.assertEqual(_balances(raw, "BTC"), (D("0.5"), D("0.4")))

    def test_explicit_zero_is_a_real_balance(self) -> None:
        raw = {"total": {"BTC": 0}, "free": {"BTC": 0}}
        self.assertEqual(_balances(raw, "BTC"), (D("0"), D("0")))

    def test_asset_absent_from_every_map_is_zero(self) -> None:
        # CCXT's parse of an empty Kraken BalanceEx response.
        raw = {"info": {}, "free": {}, "used": {}, "total": {}}
        self.assertEqual(_balances(raw, "BTC"), (D("0"), D("0")))

    def test_missing_or_null_balance_fails_closed(self) -> None:
        for raw in (
            {},
            {"total": {}},
            {"free": {}},
            {"total": {}, "free": None},
            {"total": None, "free": {}},
            {"total": {}, "free": {"BTC": "1"}},
            {"total": {"BTC": "1"}, "free": {}},
            {"BTC": None, "total": {}, "free": {}},
            {"BTC": {"total": None, "free": "1"}, "total": {}, "free": {}},
            {"total": {"BTC": None}, "free": {"BTC": "1"}},
            {"total": {"BTC": "1"}, "free": {"BTC": None}},
            {"BTC": {"total": None, "free": "1"}},
            {"total": "1", "free": {"BTC": "1"}},
        ):
            with self.assertRaises(LiveSafetyError, msg=str(raw)):
                _balances(raw, "BTC")

    def test_negative_or_inconsistent_balance_fails_closed(self) -> None:
        for raw in (
            {"BTC": {"total": "-1", "free": "0"}},
            {"BTC": {"total": "1", "free": "2"}},
        ):
            with self.assertRaises(LiveSafetyError, msg=str(raw)):
                _balances(raw, "BTC")


if __name__ == "__main__":
    unittest.main()
