"""MEXC public trade ingestion without trade IDs (D17)."""

import sys
import types
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import patch

from liquidity_mm.feed import CcxtPublicFeed, MexcTradeCollector
from liquidity_mm.model import Side


def raw(ms, price="100", qty="0.5", buy=True, rpi=False):
    return {
        "id": None,
        "price": price,
        "qty": qty,
        "time": ms,
        "isBuyerMaker": not buy,
        "tradeType": "BID" if buy else "ASK",
        "isRpi": rpi,
    }


class Exchange:
    def __init__(self, pages):
        self.pages = list(pages)
        self.params = []

    def spotPublicGetTrades(self, params):
        self.params.append(params)
        page = self.pages.pop(0)
        if isinstance(page, Exception):
            raise page
        # MEXC returns the newest trade first.
        return list(reversed(page)) if isinstance(page, list) else page


def collector(*pages):
    return MexcTradeCollector(Exchange(pages), "BTCUSDT")


class KeyTests(unittest.TestCase):
    def test_sides_follow_buyer_maker_and_trade_type(self):
        self.assertIs(MexcTradeCollector._key(raw(1, buy=True))[3], Side.BUY)
        self.assertIs(MexcTradeCollector._key(raw(1, buy=False))[3], Side.SELL)

    def test_inconsistent_or_missing_side_is_rejected(self):
        for maker, kind in (
            (False, "ASK"),
            (True, "BID"),
            (None, "BID"),
            (False, None),
        ):
            record = raw(1)
            record["isBuyerMaker"], record["tradeType"] = maker, kind
            with self.assertRaises(ValueError, msg=(maker, kind)):
                MexcTradeCollector._key(record)

    def test_rpi_trade_is_dropped(self):
        self.assertIsNone(MexcTradeCollector._key(raw(1, rpi=True)))

    def test_invalid_rpi_flag_is_rejected(self):
        for flag in (None, "false", 0):
            record = raw(1)
            record["isRpi"] = flag
            with self.assertRaises(ValueError, msg=repr(flag)):
                MexcTradeCollector._key(record)
        record = raw(1)
        del record["isRpi"]
        with self.assertRaises(ValueError):
            MexcTradeCollector._key(record)

    def test_invalid_timestamp_is_rejected(self):
        for ms in (True, "1", 1.0, -1, 253402300800000, None):
            with self.assertRaises(ValueError, msg=repr(ms)):
                MexcTradeCollector._key(raw(ms))

    def test_timestamp_bounds_are_accepted(self):
        self.assertEqual(MexcTradeCollector._key(raw(0))[0], 0)
        self.assertEqual(
            MexcTradeCollector._key(raw(253402300799999))[0], 253402300799999
        )

    def test_invalid_price_or_quantity_is_rejected(self):
        for price, qty in (("0", "1"), ("-1", "1"), ("1", "0"), ("1", "-1")):
            with self.assertRaises(ValueError, msg=(price, qty)):
                MexcTradeCollector._key(raw(1, price=price, qty=qty))
        for price, qty in (("Infinity", "1"), ("1", "NaN"), (None, "1"), ("1", None)):
            with self.assertRaises((ValueError, ArithmeticError), msg=(price, qty)):
                MexcTradeCollector._key(raw(1, price=price, qty=qty))

    def test_non_mapping_record_is_rejected(self):
        with self.assertRaises(ValueError):
            MexcTradeCollector._key([1, 2, 3])


class PollTests(unittest.TestCase):
    def test_request_asks_for_the_market_and_full_page(self):
        c = collector([raw(1)])
        c.poll()
        self.assertEqual(c.exchange.params, [{"symbol": "BTCUSDT", "limit": 1000}])

    def test_non_list_response_is_rejected(self):
        for response in ({"code": 1}, None, "[]"):
            with self.assertRaisesRegex(
                ValueError, "trade response", msg=repr(response)
            ):
                collector(response).poll()

    def test_first_page_is_history(self):
        c = collector([raw(10), raw(20)])
        self.assertEqual(c.poll(), ((), False, "bootstrap"))
        self.assertEqual(c.newest_ms, 20)

    def test_empty_first_page_bootstraps_again(self):
        c = collector([], [raw(10)], [raw(5), raw(10), raw(30)])
        self.assertEqual(c.poll()[2], "bootstrap")
        self.assertIsNone(c.newest_ms)
        self.assertEqual(c.poll()[2], "bootstrap")
        trades, flow, status = c.poll()
        self.assertEqual((len(trades), flow, status), (1, True, "complete"))

    def test_new_trades_are_returned_in_time_order(self):
        c = collector(
            [raw(10), raw(20)],
            [raw(15), raw(20), raw(30, buy=False), raw(40, "101", "0.1")],
        )
        c.poll()
        trades, flow, status = c.poll()
        self.assertEqual((flow, status), (True, "complete"))
        self.assertEqual(
            [t.trade_id for t in trades], ["30:100:0.5:sell:1", "40:101:0.1:buy:1"]
        )
        self.assertEqual(
            trades[0].timestamp,
            datetime(1970, 1, 1, 0, 0, 0, 30000, tzinfo=timezone.utc),
        )
        self.assertEqual(
            (trades[1].price, trades[1].quantity), (Decimal("101"), Decimal("0.1"))
        )
        self.assertEqual(c.newest_ms, 40)

    def test_trades_older_than_the_last_seen_millisecond_are_not_counted(self):
        c = collector([raw(10), raw(20)], [raw(5), raw(10), raw(20), raw(25)])
        c.poll()
        trades, _, _ = c.poll()
        self.assertEqual([t.trade_id for t in trades], ["25:100:0.5:buy:1"])

    def test_boundary_trade_already_seen_is_not_repeated(self):
        c = collector([raw(10), raw(20)], [raw(10), raw(20)])
        c.poll()
        self.assertEqual(c.poll(), ((), True, "complete"))

    def test_extra_identical_trade_at_the_boundary_is_new(self):
        c = collector([raw(10), raw(20)], [raw(10), raw(20), raw(20)])
        c.poll()
        trades, _, _ = c.poll()
        self.assertEqual([t.trade_id for t in trades], ["20:100:0.5:buy:2"])
        self.assertEqual(c.boundary, {(20, "100", "0.5", Side.BUY): 2})

    def test_identical_trades_after_the_boundary_get_distinct_ids(self):
        c = collector([raw(10), raw(20)], [raw(10), raw(20), raw(30), raw(30)])
        c.poll()
        trades, _, _ = c.poll()
        self.assertEqual(
            [t.trade_id for t in trades], ["30:100:0.5:buy:1", "30:100:0.5:buy:2"]
        )

    def test_page_without_overlap_is_a_gap(self):
        c = collector(
            [raw(10), raw(20)], [raw(20), raw(30)], [raw(25), raw(30), raw(35)]
        )
        c.poll()
        self.assertEqual(c.poll(), ((), False, "overlap_gap"))
        self.assertEqual(c.newest_ms, 30)
        trades, flow, _ = c.poll()
        self.assertEqual(
            ([t.trade_id for t in trades], flow), (["35:100:0.5:buy:1"], True)
        )

    def test_page_starting_after_the_last_seen_time_is_a_gap(self):
        c = collector([raw(10), raw(20)], [raw(21), raw(30)])
        c.poll()
        self.assertEqual(c.poll()[2], "overlap_gap")

    def test_empty_page_after_bootstrap_is_a_gap(self):
        c = collector([raw(10), raw(20)], [])
        c.poll()
        self.assertEqual(c.poll(), ((), False, "overlap_gap"))
        self.assertIsNone(c.newest_ms)
        self.assertEqual(c.boundary, {})

    def test_time_regression_is_rejected_and_state_kept(self):
        c = collector([raw(10), raw(20)], [raw(5), raw(15)])
        c.poll()
        before = c.checkpoint()
        with self.assertRaisesRegex(ValueError, "regressed"):
            c.poll()
        self.assertEqual(c.checkpoint(), before)

    def test_disappeared_boundary_trade_is_rejected_and_state_kept(self):
        c = collector([raw(10), raw(20), raw(20)], [raw(10), raw(20), raw(30)])
        c.poll()
        before = c.checkpoint()
        with self.assertRaisesRegex(ValueError, "disappeared"):
            c.poll()
        self.assertEqual(c.checkpoint(), before)

    def test_rpi_trades_are_neither_flow_nor_overlap(self):
        c = collector(
            [raw(10), raw(20)],
            [raw(5, rpi=True), raw(15), raw(20), raw(30, rpi=True), raw(40)],
        )
        c.poll()
        trades, _, _ = c.poll()
        self.assertEqual([t.trade_id for t in trades], ["40:100:0.5:buy:1"])

    def test_only_rpi_trades_older_than_boundary_is_a_gap(self):
        c = collector([raw(10), raw(20)], [raw(5, rpi=True), raw(30)])
        c.poll()
        self.assertEqual(c.poll()[2], "overlap_gap")

    def test_checkpoint_restore_round_trip(self):
        c = collector([raw(10), raw(20)], [raw(10), raw(20), raw(30)])
        c.poll()
        state = c.checkpoint()
        c.poll()
        c.restore(state)
        self.assertEqual(c.checkpoint(), state)
        state[1].clear()
        self.assertNotEqual(c.boundary, {})

    def test_request_error_propagates_without_state_change(self):
        c = collector([raw(10), raw(20)], ConnectionError("timeout"))
        c.poll()
        before = c.checkpoint()
        with self.assertRaises(ConnectionError):
            c.poll()
        self.assertEqual(c.checkpoint(), before)


class FeedWiringTests(unittest.TestCase):
    def build(self, venue, with_trades):
        class Venue:
            def __init__(self, options):
                self.markets = {"BTC/USDT": {}}
                self.has = {}

            def load_markets(self):
                return self.markets

            def market(self, symbol):
                return {"id": "BTCUSDT"}

        module = types.SimpleNamespace(exchanges=["kraken", "mexc", "binance"])
        for name in module.exchanges:
            setattr(module, name, Venue)
        with patch.dict(sys.modules, {"ccxt": module}):
            return CcxtPublicFeed(venue, "BTC/USDT", with_trades=with_trades)

    def test_mexc_uses_the_mexc_collector(self):
        feed = self.build("mexc", True)
        self.assertIsInstance(feed.trade_collector, MexcTradeCollector)
        self.assertEqual(feed.trade_collector.market_id, "BTCUSDT")

    def test_kraken_keeps_the_kraken_collector(self):
        from liquidity_mm.feed import KrakenTradeCollector

        self.assertIsInstance(
            self.build("kraken", True).trade_collector, KrakenTradeCollector
        )

    def test_other_venues_cannot_read_trades(self):
        with self.assertRaisesRegex(ValueError, "kraken and mexc"):
            self.build("binance", True)

    def test_no_collector_without_trades(self):
        for venue in ("kraken", "mexc", "binance"):
            self.assertIsNone(self.build(venue, False).trade_collector)

    def test_rejected_tick_rewinds_the_mexc_collector(self):
        feed = self.build("mexc", True)
        books = [
            {"bids": [[99, 1]], "asks": [[101, 1]]},
            {"bids": [[101, 1]], "asks": [[99, 1]]},
            {"bids": [[99, 1]], "asks": [[101, 1]]},
        ]
        feed.exchange.fetch_order_book = lambda symbol, limit=5: books.pop(0)
        feed.trade_collector.exchange = Exchange(
            [
                [raw(10), raw(20)],
                [raw(10), raw(20), raw(30)],
                [raw(10), raw(20), raw(30)],
            ]
        )
        feed.poll()
        with self.assertRaises(ValueError):
            feed.poll()
        tick = feed.poll()
        self.assertEqual(
            [t.trade_id for t in tick.external_trades], ["30:100:0.5:buy:1"]
        )


if __name__ == "__main__":
    unittest.main()
