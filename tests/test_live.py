"""No real exchange access: live order controller tests use an injected fake venue."""

from __future__ import annotations

from dataclasses import replace
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from liquidity_mm.config import Config
from liquidity_mm.live import (
    AccountLock,
    DurableAudit,
    KrakenSpotVenue,
    LiveController,
    LiveLimits,
    LiveSafetyError,
    live_check,
    run_live,
)
from liquidity_mm.model import D
from liquidity_mm.cli import main


class FakeVenue:
    def __init__(self) -> None:
        self.orders = {}
        self.next_id = 0
        self.calls: list[tuple] = []
        self.fail_create = False
        self.fail_cleanup = False
        self.unknown_open = False
        self.balances = {
            "BTC": {"total": "0.005", "free": "0.005"},
            "USDT": {"total": "500", "free": "500"},
        }
        self.book = {
            "bids": [["60000", "0.2"], ["59999", "0.2"]],
            "asks": [["60001", "0.2"], ["60002", "0.2"]],
        }
        self.closed = False

    def market_info(self, symbol):
        return {
            "symbol": symbol,
            "spot": True,
            "active": True,
            "margin": False,
            "contract": False,
            "limits": {"amount": {"min": 0.0001}, "cost": {"min": 5}},
            "precision": {"price": 0.01, "amount": 0.00001},
        }

    def maker_fee_fraction(self, symbol):
        return D("0.0016")

    def balance(self):
        return self.balances

    def open_orders(self):
        rows = [dict(row) for row in self.orders.values() if row["status"] == "open"]
        if self.unknown_open:
            rows.append({"id": "foreign_order", "side": "buy"})
        return rows

    def order(self, order_id, symbol):
        return dict(self.orders[order_id])

    def order_book(self, symbol):
        return self.book

    def precision(self, symbol, price, quantity):
        return price, quantity

    def place(self, symbol, quote, client_id):
        self.calls.append(
            (
                "place",
                symbol,
                quote.side.value,
                str(quote.price),
                str(quote.quantity),
                client_id,
            )
        )
        if self.fail_create:
            # Mimic a lost acknowledgement after an accepted exchange order.
            self._add_order(symbol, quote, client_id)
            raise TimeoutError("Ambiguous create response")
        return self._add_order(symbol, quote, client_id)

    def _add_order(self, symbol, quote, client_id):
        self.next_id += 1
        order_id = f"order-{self.next_id}"
        self.orders[order_id] = {
            "id": order_id,
            "symbol": symbol,
            "side": quote.side.value,
            "type": "limit",
            "status": "open",
            "filled": 0,
            "cost": 0,
            "amount": str(quote.quantity),
            "price": str(quote.price),
            "postOnly": True,
        }
        return {"id": order_id}

    def cancel(self, order_id, symbol):
        self.calls.append(("cancel", order_id))
        self.orders[order_id]["status"] = "canceled"

    def cancel_all(self):
        self.calls.append(("cancel_all",))
        if self.fail_cleanup:
            raise RuntimeError("cancel failed")
        for order in self.orders.values():
            order["status"] = "canceled"

    def deadman(self, timeout_ms):
        self.calls.append(("deadman", timeout_ms))

    def close(self):
        self.closed = True


class FakeClock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class ConnectionDiagnosticsTests(unittest.TestCase):
    def test_public_check_only_uses_public_endpoints(self):
        from liquidity_mm.live import public_check

        class PublicStub:
            def __init__(self):
                self.calls = []

            def load_markets(self):
                self.calls.append("load_markets")

            def market(self, symbol):
                self.calls.append("market")
                return {"spot": True, "active": True}

            def fetch_order_book(self, symbol, limit=5):
                self.calls.append("fetch_order_book")
                return {"bids": [["60000", "1"]], "asks": [["60001", "1"]]}

            def __getattr__(self, name):
                if name.startswith("private") or name.startswith("fetch_balance"):
                    raise AssertionError("Authenticated endpoint should not be used")
                raise AttributeError(name)

        stub = PublicStub()
        result = public_check(Config(), exchange=stub)
        self.assertEqual(result["mode"], "PUBLIC_ONLY_CHECK")
        self.assertEqual(result["can_submit_real_orders"], False)
        self.assertEqual(stub.calls, ["load_markets", "market", "fetch_order_book"])

    def test_public_check_market_timeout_identifies_stage(self):
        from liquidity_mm.live import public_check

        class TimeoutStub:
            def load_markets(self):
                raise TimeoutError("sensitive endpoint details must not be displayed")

        with self.assertRaisesRegex(
            LiveSafetyError, "public_market_catalog: TimeoutError"
        ) as error:
            public_check(Config(), exchange=TimeoutStub())
        self.assertNotIn("sensitive endpoint", str(error.exception))

    def test_public_check_book_timeout_identifies_stage(self):
        from liquidity_mm.live import public_check

        class TimeoutStub:
            def load_markets(self):
                return None

            def market(self, symbol):
                return {"spot": True, "active": True}

            def fetch_order_book(self, symbol, limit=5):
                raise TimeoutError("secret example")

        with self.assertRaisesRegex(LiveSafetyError, "public_order_book: TimeoutError"):
            public_check(Config(), exchange=TimeoutStub())

    def test_live_check_private_orders_timeout_identifies_stage(self):
        class PrivateTimeout(FakeVenue):
            def open_orders(self):
                raise TimeoutError("auth detail")

        venue = PrivateTimeout()
        with self.assertRaisesRegex(
            LiveSafetyError, "private_open_orders: TimeoutError"
        ):
            live_check(Config(), venue=venue)
        self.assertTrue(venue.closed)

    def test_live_adapter_public_market_first_and_no_private_call(self):
        from unittest.mock import MagicMock
        import sys
        import types

        fake = MagicMock()
        fake.load_markets.side_effect = TimeoutError("sensitive URL")
        fake.close.return_value = None
        module = types.SimpleNamespace(kraken=lambda options: fake)
        with (
            patch.dict(sys.modules, {"ccxt": module}),
            patch.dict(
                os.environ,
                {"KRAKEN_API_KEY": "test-key", "KRAKEN_API_SECRET": "test-secret"},
            ),
        ):
            with self.assertRaisesRegex(
                LiveSafetyError, "public_market_catalog: TimeoutError"
            ) as error:
                KrakenSpotVenue()
        self.assertNotIn("sensitive URL", str(error.exception))
        fake.load_markets.assert_called_once()
        fake.fetch_balance.assert_not_called()
        fake.fetch_open_orders.assert_not_called()
        fake.close.assert_called_once()

    def test_live_adapter_reports_close_failure_with_original_cause(self):
        from unittest.mock import MagicMock
        import sys
        import types

        fake = MagicMock()
        fake.load_markets.side_effect = TimeoutError("sensitive URL")
        fake.close.side_effect = OSError("socket detail")
        module = types.SimpleNamespace(kraken=lambda options: fake)
        with (
            patch.dict(sys.modules, {"ccxt": module}),
            patch.dict(
                os.environ,
                {"KRAKEN_API_KEY": "test-key", "KRAKEN_API_SECRET": "test-secret"},
            ),
        ):
            with self.assertRaises(LiveSafetyError) as error:
                KrakenSpotVenue()
        message = str(error.exception)
        self.assertIn("public_market_catalog: TimeoutError", message)
        self.assertIn("exchange close also failed: OSError", message)
        self.assertNotIn("sensitive URL", message)
        self.assertNotIn("socket detail", message)


class LiveTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.config = replace(
            Config(),
            base_order_amount=D("0.001"),
            initial_base=D("0.005"),
            target_base=D("0.005"),
            max_base=D("0.02"),
            quote_refresh_bps=D("2"),
            half_spread_bps=D("24"),
        )
        self.limits = LiveLimits(D("100"), D("15"), 2, 10)
        self.venue = FakeVenue()
        self.clock = FakeClock()
        self.audit = DurableAudit(self.root / "audit.jsonl")
        self.addCleanup(self.audit.close)

    def controller(self, *, stop_file=None):
        return LiveController(
            self.config,
            self.limits,
            self.venue,
            self.audit,
            stop_file=stop_file or self.root / "STOP",
            clock=self.clock,
            sleeper=self.clock.sleep,
        )

    def events(self):
        return [
            json.loads(line)
            for line in (self.root / "audit.jsonl").read_text().splitlines()
        ]

    def test_live_limit_validation_and_invalid_duration(self):
        for limits in (
            LiveLimits(D("0"), D("1")),
            LiveLimits(D("501"), D("1")),
            LiveLimits(D("20"), D("501")),
            LiveLimits(D("20"), D("10"), cycles=0),
            LiveLimits(D("20"), D("10"), poll_seconds=25),
        ):
            with self.assertRaises(LiveSafetyError):
                limits.validate(self.config)

    def test_read_only_check_never_submits_anything(self):
        result = live_check(self.config, venue=self.venue)
        self.assertEqual(result["account_maker_fee_bps"], "16.0000")
        self.assertEqual(result["mode"], "READ_ONLY_LIVE_CHECK")
        self.assertFalse(result["can_submit_real_orders"])
        self.assertFalse(self.venue.calls)

    def test_read_only_check_reports_an_empty_account(self):
        # CCXT's parse of Kraken's BalanceEx for an account holding nothing.
        self.venue.balances = {"info": {}, "free": {}, "used": {}, "total": {}}
        result = live_check(self.config, venue=self.venue)
        self.assertEqual((result["base_total"], result["quote_total"]), ("0", "0"))
        self.assertEqual(result["account_maker_fee_bps"], "16.0000")
        self.assertFalse(self.venue.calls)

    def test_normal_run_post_only_one_per_side_and_cleanup(self):
        result = self.controller().run()
        self.assertEqual(result["mode"], "LIVE")
        self.assertEqual(result["counts"]["placements"], 2)
        self.assertEqual(result["applied_maker_fee_bps"], "16.0000")
        self.assertEqual(sum(c[0] == "place" for c in self.venue.calls), 2)
        self.assertEqual(
            {c[2] for c in self.venue.calls if c[0] == "place"}, {"buy", "sell"}
        )
        self.assertTrue(
            all(len(c[-1]) == 32 for c in self.venue.calls if c[0] == "place")
        )
        self.assertEqual(self.venue.open_orders(), [])
        self.assertEqual([c[-1] for c in self.venue.calls if c[0] == "deadman"][-1], 0)
        kinds = {e["event"] for e in self.events()}
        self.assertTrue(
            {
                "deadman_armed",
                "create_intent",
                "create_ack",
                "account_cancel_all_ack",
                "deadman_disarmed",
            }
            <= kinds
        )

    def test_stop_file_blocks_orders_then_disarms(self):
        stop = self.root / "STOP"
        stop.touch()
        with self.assertRaises(LiveSafetyError):
            self.controller(stop_file=stop).run()
        self.assertFalse(any(c[0] == "place" for c in self.venue.calls))
        self.assertTrue(any(c == ("cancel_all",) for c in self.venue.calls))

    def test_exclusive_account_rejects_open_orders_before_arming(self):
        self.venue.unknown_open = True
        with self.assertRaises(LiveSafetyError):
            self.controller().run()
        self.assertEqual(self.venue.calls, [])

    def test_ambiguous_create_cancels_account(self):
        self.venue.fail_create = True
        with self.assertRaises(LiveSafetyError):
            self.controller().run()
        self.assertEqual(self.venue.open_orders(), [])
        self.assertEqual(self.venue.calls[-1], ("deadman", 0))
        kinds = [e["event"] for e in self.events()]
        self.assertIn("create_intent", kinds)
        self.assertNotIn("create_ack", kinds)
        self.assertIn("account_cancel_all_ack", kinds)

    def test_failed_cancel_keeps_deadman_active(self):
        self.venue.fail_cleanup = True
        with self.assertRaises(LiveSafetyError):
            self.controller().run()
        self.assertNotIn(("deadman", 0), self.venue.calls)
        self.assertIn(
            "cleanup_unconfirmed_deadman_active", [e["event"] for e in self.events()]
        )

    def test_market_not_spot_rejected(self):
        self.venue.market_info = lambda symbol: {
            "symbol": symbol,
            "spot": False,
            "active": True,
        }
        with self.assertRaises(LiveSafetyError):
            self.controller().run()
        self.assertEqual(self.venue.calls, [])

    def test_price_jump_triggers_fail_closed(self):
        controller = self.controller()
        controller.preflight()
        self.venue.book["bids"][0][0] = "59000"
        self.venue.book["bids"][1][0] = "58999"
        with self.assertRaises(LiveSafetyError):
            controller.run()
        self.assertEqual(self.venue.open_orders(), [])

    def test_partial_fill_is_observed_not_conjured_into_realized_profit(self):
        controller = self.controller()
        controller.preflight()
        controller._arm()
        book = controller._check_book(self.venue.order_book("BTC/USDT"))
        controller._make_quotes(book, self.venue.balance())
        buy = controller.orders[next(s for s in controller.orders if s.value == "buy")]
        self.venue.orders[buy.order_id]["filled"] = 0.0004
        self.venue.orders[buy.order_id]["cost"] = 23.98
        controller._reconcile(self.venue.open_orders())
        self.assertEqual(controller.counts.filled_base, D("0.0004"))
        self.assertIn("exchange_fill_observed", [e["event"] for e in self.events()])

    def test_unknown_filled_data_halts(self):
        controller = self.controller()
        controller.preflight()
        controller._arm()
        book = controller._check_book(self.venue.order_book("BTC/USDT"))
        controller._make_quotes(book, self.venue.balance())
        order = self.venue.orders[next(iter(self.venue.orders))]
        del order["filled"]
        with self.assertRaises(LiveSafetyError):
            controller._reconcile(self.venue.open_orders())

    def test_creds_not_written_in_audit(self):
        controller = self.controller()
        controller.run()
        text = (self.root / "audit.jsonl").read_text()
        self.assertNotIn("KRAKEN_API_SECRET", text)
        self.assertNotIn("KRAKEN_API_KEY", text)

    def test_account_lock_rejects_second_instance(self):
        first = AccountLock("fake_key", base=self.root / "lock")
        self.addCleanup(first.close)
        with self.assertRaises(LiveSafetyError):
            AccountLock("fake_key", base=self.root / "lock")

    def test_live_cli_requires_dual_arm(self):
        argv = [
            "live",
            "--arm-live",
            "I_UNDERSTAND_LIVE_ORDERS",
            "--max-order-notional-quote",
            "20",
            "--max-drawdown-quote",
            "10",
        ]
        with patch.dict(os.environ, {"LIQUIDITY_MM_LIVE": "NO"}):
            self.assertEqual(main(argv), 2)

    def test_ccxt_adapter_sets_strict_post_only_limit_params(self):
        class Stub:
            def __init__(self):
                self.calls = []

            def create_order(self, *args):
                self.calls.append(args)
                return {"id": "x"}

            def cancel_all_orders_after(self, value):
                self.calls.append(("deadman", value))

        adapter = object.__new__(KrakenSpotVenue)
        adapter.exchange = Stub()
        from liquidity_mm.model import Quote, Side

        adapter.place("BTC/USDT", Quote(Side.BUY, D("60000"), D("0.001")), "f" * 32)
        args = adapter.exchange.calls[0]
        self.assertEqual(args[:3], ("BTC/USDT", "limit", "buy"))
        self.assertEqual(args[-1]["postOnly"], True)
        self.assertEqual(args[-1]["timeInForce"], "GTC")
        self.assertEqual(args[-1]["clientOrderId"], "f" * 32)
        adapter.deadman(60000)
        self.assertEqual(adapter.exchange.calls[1], ("deadman", 60000))

    def test_run_live_uses_exclusive_directory_and_explicit_key(self):
        with patch.dict(
            os.environ, {"KRAKEN_API_KEY": "fake_key", "LIQUIDITY_MM_LIVE": "YES"}
        ):
            result = run_live(
                self.config,
                self.limits,
                self.root / "session",
                venue=self.venue,
                consent_token="I_UNDERSTAND_LIVE_ORDERS",
                clock=self.clock,
                sleeper=self.clock.sleep,
            )
        self.assertEqual(result["counts"]["placements"], 2)
        self.assertTrue((self.root / "session" / "live_report.json").exists())
        with patch.dict(
            os.environ, {"KRAKEN_API_KEY": "fake_key", "LIQUIDITY_MM_LIVE": "YES"}
        ):
            with self.assertRaises(LiveSafetyError):
                run_live(
                    self.config,
                    self.limits,
                    self.root / "session",
                    venue=FakeVenue(),
                    consent_token="I_UNDERSTAND_LIVE_ORDERS",
                )

    def test_live_account_exceeds_config_position_limit(self):
        self.venue.balances["BTC"]["total"] = "0.021"
        self.venue.balances["BTC"]["free"] = "0.021"
        with self.assertRaises(LiveSafetyError):
            self.controller().run()
        self.assertEqual(self.venue.calls, [])

    def test_insufficient_balances_cannot_create_orders(self):
        self.venue.balances["USDT"]["total"] = "0.01"
        self.venue.balances["USDT"]["free"] = "0.01"
        self.venue.balances["BTC"]["total"] = "0"
        self.venue.balances["BTC"]["free"] = "0"
        result = self.controller().run()
        self.assertEqual(result["counts"]["placements"], 0)
        self.assertEqual(self.venue.open_orders(), [])

    def test_wrong_quote_side_or_price_prevents_taker(self):
        from liquidity_mm.model import Quote, Side

        controller = self.controller()
        controller.preflight()
        tick = controller._check_book(self.venue.order_book("BTC/USDT"))
        buy = Quote(Side.BUY, D("60002"), D("0.001"))
        sell = Quote(Side.SELL, D("60000"), D("0.001"))
        self.assertFalse(controller._can_place(buy, tick, self.venue.balance()))
        self.assertFalse(controller._can_place(sell, tick, self.venue.balance()))

    def test_exchange_amount_and_price_modified_order_rejected(self):
        controller = self.controller()
        controller.preflight()
        tick = controller._check_book(self.venue.order_book("BTC/USDT"))
        controller._make_quotes(tick, self.venue.balance())
        key = next(iter(self.venue.orders))
        self.venue.orders[key]["price"] = "1"
        with self.assertRaises(LiveSafetyError):
            controller._reconcile(self.venue.open_orders())

    def test_stale_timestamp_book_rejected(self):
        controller = self.controller()
        self.venue.book["timestamp"] = 1000
        with self.assertRaises(LiveSafetyError):
            controller.preflight()

    def test_unsafe_data_after_first_cycle_cancels_everything(self):
        original_sleep = self.clock.sleep

        def sleep_and_break(seconds):
            original_sleep(seconds)
            self.venue.unknown_open = True

        controller = LiveController(
            self.config,
            self.limits,
            self.venue,
            self.audit,
            stop_file=self.root / "STOP",
            clock=self.clock,
            sleeper=sleep_and_break,
        )
        with self.assertRaises(LiveSafetyError):
            controller.run()
        self.assertIn(("cancel_all",), self.venue.calls)
        self.assertIn("halt", [e["event"] for e in self.events()])

    def test_minimum_exchange_cost_honored(self):
        from liquidity_mm.model import Quote, Side

        controller = self.controller()
        controller.preflight()
        controller.exchange_min_cost = D("100")
        tick = controller._check_book(self.venue.order_book("BTC/USDT"))
        self.assertFalse(
            controller._can_place(
                Quote(Side.BUY, D("59900"), D("0.001")), tick, self.venue.balance()
            )
        )

    def test_cancel_replace_never_has_two_orders_same_side(self):
        controller = self.controller()
        controller.preflight()
        tick = controller._check_book(self.venue.order_book("BTC/USDT"))
        controller._make_quotes(tick, self.venue.balance())
        self.clock.sleep(15)
        self.venue.book["bids"][0][0] = "60009"
        self.venue.book["bids"][1][0] = "60008"
        self.venue.book["asks"][0][0] = "60010"
        self.venue.book["asks"][1][0] = "60011"
        new_tick = controller._check_book(self.venue.order_book("BTC/USDT"))
        controller._make_quotes(new_tick, self.venue.balance())
        self.assertLessEqual(len(controller.orders), 2)
        self.assertLessEqual(
            sum(
                1
                for r in self.venue.orders.values()
                if r["status"] == "open" and r["side"] == "buy"
            ),
            1,
        )
        self.assertLessEqual(
            sum(
                1
                for r in self.venue.orders.values()
                if r["status"] == "open" and r["side"] == "sell"
            ),
            1,
        )

    def test_runtime_kill_file_during_sleep_prevents_next_quotes(self):
        stop = self.root / "STOP"

        def sleep_and_stop(seconds):
            self.clock.sleep(seconds)
            stop.touch()

        controller = LiveController(
            self.config,
            self.limits,
            self.venue,
            self.audit,
            stop_file=stop,
            clock=self.clock,
            sleeper=sleep_and_stop,
        )
        with self.assertRaises(LiveSafetyError):
            controller.run()
        self.assertEqual(controller.counts.ticks, 1)
        self.assertEqual(self.venue.open_orders(), [])

    def test_actual_maker_fee_blocks_unsafe_narrow_spread(self):
        controller = self.controller()
        controller.preflight()
        self.assertEqual(controller.applied_maker_fee_bps, D("16"))
        tick = controller._check_book(self.venue.order_book("BTC/USDT"))
        from liquidity_mm.model import Quote, Side

        self.assertFalse(
            controller._can_place(
                Quote(Side.BUY, D("59910"), D("0.001")), tick, self.venue.balance()
            )
        )

    def test_fee_unavailable_aborts_before_deadman_or_orders(self):
        def unavailable(_):
            raise OSError("Trading fee API unavailable")

        self.venue.maker_fee_fraction = unavailable
        with self.assertRaises(OSError):
            self.controller().run()
        self.assertEqual(self.venue.calls, [])

    def test_run_live_python_api_rejects_missing_arm(self):
        with patch.dict(
            os.environ, {"KRAKEN_API_KEY": "fake_key", "LIQUIDITY_MM_LIVE": "YES"}
        ):
            with self.assertRaises(LiveSafetyError):
                run_live(
                    self.config, self.limits, self.root / "refused", venue=self.venue
                )
        self.assertFalse((self.root / "refused").exists())


if __name__ == "__main__":
    unittest.main()
