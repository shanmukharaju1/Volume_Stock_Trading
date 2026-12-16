"""Offline-only checks for the paper strategy, replay and broker boundaries."""
import asyncio
import io
import json
import sys
import tempfile
import unittest
from contextlib import ExitStack, redirect_stdout
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import broker_executor as broker
import compare_exits as replay
import historical_loader as history
import paper_trader
import stream_tracker as stream


class PaperTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.now = datetime(2026, 12, 17, 9, 14, 55)
        stack = ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(redirect_stdout(io.StringIO()))
        stack.enter_context(patch.multiple(stream, BASE_DIR=self.root, LIVE_MODE=False,
                                         RECORD_ONLY=False, PAPER_SESSION=True,
                                         ENABLE_STAIR_SLEEVE=False, ENABLE_P8_CATALYST=False,
                                         get_access_token=lambda: "offline",
                                         load_token_map=lambda: ({"ABC": "1"}, {"1": "ABC"}),
                                         trader=None))
        stack.enter_context(patch.object(history, "HDFC_HIST_CACHE", self.root / "quotes.sqlite3"))
        for module in (stream, history, paper_trader):
            stack.enter_context(patch.object(module, "now_ist", lambda: self.now))
        stack.enter_context(patch("requests.sessions.Session.request", side_effect=AssertionError("network")))

    def test_check_and_halt(self):
        stream.check()
        self.assertFalse((self.root / "logs").exists())

    def test_no_live_cli(self):
        with patch.object(sys, "argv", ["stream_tracker.py", "--live"]), self.assertRaises(SystemExit):
            stream.main()

    def test_first_top_budget_only_applies_once(self):
        stamp = "2026-12-17 10:00:00"
        def signal(symbol):
            return stream.SpikeAlert(symbol, stamp, 100, 1000, 250, 4, 4, True,
                                     "TOP GAINER SURGE", atr_pct=0.4)
        trader = stream.make_trader(self.root)
        self.assertIsNone(trader.evaluate_entry(signal("SKIP"), 0, stamp))
        first = trader.evaluate_entry(signal("ABC"), 100, stamp)
        self.assertEqual(first.initial_quantity, int(49750 // first.entry_price))
        self.assertEqual(first.stop_loss_pct, 0.9)
        trader.update_price("ABC", 108, stamp, False)
        restored = stream.make_trader(self.root)
        next_trade = restored.evaluate_entry(signal("DEF"), 100, stamp)
        self.assertEqual(next_trade.initial_quantity, int(99500 // next_trade.entry_price))

    def test_first_non_top_uses_normal_budget(self):
        stamp = "2026-12-17 10:00:00"
        trader = stream.make_trader(self.root)
        signal = stream.SpikeAlert("ABC", stamp, 100, 1000, 250, 4, 4, True, "GRADUAL CLIMBER")
        first = trader.evaluate_entry(signal, 100, stamp)
        self.assertEqual(first.initial_quantity, int(99500 // first.entry_price))

    def test_restored_position(self):
        trader = stream.make_trader(self.root)
        stamp = "2026-12-17 10:00:00"
        alert = stream.SpikeAlert("ABC", stamp, 100, 1000, 250, 4, 4, True, "TOP GAINER SURGE")
        self.assertIsNotNone(trader.evaluate_entry(alert, 100, stamp))
        restored = stream.make_trader(self.root)
        self.assertEqual(restored.trades_today, 1)
        self.assertIn("ABC", restored.open_positions)
        self.assertFalse(restored.can_open_new_trade()[0])

    def simulate(self, ticks):
        def warm(symbols, previous_closes):
            previous_closes["ABC"] = 100
            return {}

        class FakeSocket:
            async def __aenter__(sock):
                return sock

            async def __aexit__(sock, *args):
                pass

            async def send(sock, msg):
                self.assertEqual(set(json.loads(msg)), {"heart_beat", "subscribe"})

            async def recv(sock):
                await asyncio.sleep(.31)
                hour, minute, price, volume = ticks.pop(0) if ticks else (15, 30, 104, 210000)
                self.now = self.now.replace(hour=hour, minute=minute, second=2)
                return json.dumps(dict(token="NSE_1", ltp=price, volume=volume))

        stream.trader = stream.make_trader(self.root)
        with patch.object(stream, "preload_intraday_history", warm), \
                patch.object(stream.websockets, "connect", return_value=FakeSocket()):
            asyncio.run(asyncio.wait_for(stream.stream_and_track(), 6))
        self.assertFalse(stream.trader.open_positions)
        return stream.trader.log_file.read_text(encoding="utf-8")

    def test_gap_and_close(self):
        log = self.simulate([(9, 15, 103, 200000), (9, 16, 103.5, 202000), (9, 17, 105.5, 203000), (15, 28, 105.6, 209000), (15, 29, 105.7, 210000)])
        self.assertIn("EOD_1529_EXIT", log)
        self.assertEqual(stream.trader.trades_today, 1)
        self.assertIn("2026-12-17 15:29:00", history._load_local_bar_store()["ABC"])

    def test_gap_timer(self):
        log = self.simulate([(9, 15, 103, 200000), (9, 16, 103.5, 202000), (9, 41, 104, 210000)])
        self.assertIn("GAP_TSTOP", log)

    def test_stale_gap_quote(self):
        self.simulate([(9, 15, 103, 200000), (9, 17, 0, 0)])
        self.assertEqual(stream.trader.trades_today, 0)


class ReplayTests(unittest.TestCase):
    def test_sizing_comparison_preserves_exit(self):
        stamp = "2026-12-17 10:00:00"
        signal = stream.SpikeAlert("ABC", stamp, 100, 1000, 250, 4, 4, True, "TOP GAINER SURGE")
        bars = [dict(open=100, high=101, low=98, close=99, volume=10,
                     timestamp="2026-12-17 " + t) for t in replay.CLOCK]
        def simulate(rule, prior_entries):
            model = replay.Replay({"ABC": bars}, rule, 5)
            return model.simulate(signal, stamp, 99500, 0.4, 2000, prior_entries=prior_entries)
        regular = simulate("dynamic", 0)
        reduced = simulate("half_first_top", 0)
        self.assertEqual(reduced[2], int(49750 // reduced[1]))
        self.assertEqual(regular[2], int(99500 // regular[1]))
        self.assertEqual(regular[3:], reduced[3:])
        self.assertEqual(regular, simulate("half_first_top", 1))

    def test_stop_gaps_and_missing_data(self):
        bars = [dict(open=96, high=97, low=95, close=96, volume=10)]
        result = replay.simulate_exit(bars, 0, 100, 10, 1, 2000, "dynamic", False, 0)
        self.assertEqual(result[1], 96)
        self.assertIsNone(replay.simulate_exit([None], 0, 100, 10, 1, 2000, "dynamic", False, 0))

    def test_weak_exit_uses_next_open(self):
        bars = [dict(open=100, high=100.25, low=99, close=99.5, volume=10) for _ in range(6)]
        bars[-1]["open"] = 99.3
        result = replay.simulate_exit(bars, 0, 100, 10, 1, 2000, "top5m", True, 0)
        self.assertEqual((result[0], result[1], result[3]), (5, 99.3, "WEAK5"))


class BrokerTests(unittest.TestCase):
    def setUp(self):
        self.executor = object.__new__(broker.HDFCBrokerExecutor)
        self.executor.is_live = True
        self.executor.reconciliation = None
        stack = ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(patch("requests.sessions.Session.request", side_effect=AssertionError("network")))

    def test_paper_release(self):
        with self.assertRaisesRegex(RuntimeError, "Paper-only"):
            broker.HDFCBrokerExecutor(is_live=True)
        self.assertFalse(self.executor._send_order("1", "BUY", 1, 100)[0])
        self.assertFalse(self.executor._cancel_order("1")[0])

    def test_entry_notional_and_product(self):
        with patch.object(broker, "LIVE_ORDERS_APPROVED", True), patch.object(broker, "get_auth_headers") as auth:
            self.assertFalse(self.executor._send_order("1", "BUY", 1001, 100)[0])
            self.assertFalse(self.executor._send_order("1", "SELL", 1, 100, product="INTRADAY")[0])
            auth.assert_not_called()

    def test_uncertain_fills(self):
        for status, qty, price in [("PENDING", 0, 0), ("PARTIALLY FILLED", 2, 100),
                                   ("FILLED", 0, 100), ("FILLED", 5, 0), ("CANCELLED", 2, 100),
                                   ("UNFILLED", 0, 0), ("NOT TRADED", 0, 0)]:
            with patch.object(self.executor, "_poll_order_once", return_value=(status, qty, price, "")):
                result = self.executor._verify_order_fill("1", 5, 99, wait_sec=0)
                self.assertEqual(result[0], "UNRESOLVED")
        self.assertEqual(self.executor._verify_order_fill("SUBMITTED", 5, 99)[1:3], (0, 0.0))

    def test_confirmed_fill(self):
        with patch.object(self.executor, "_poll_order_once", return_value=("FILLED", 5, 100, "")):
            self.assertEqual(self.executor._verify_order_fill("1", 5, 99, wait_sec=0)[:3], ("FILLED", 5, 100))

    def test_pending_exit_keeps_position_and_blocks_repeat(self):
        ex = self.executor
        ex.open_positions = {"ABC": dict(quantity=5, entry_price=100, tick_paise=5, security_id="1")}
        ex.realized_pnl_today = 0
        with patch.object(ex, "_send_order", return_value=(True, "X")) as send, \
                patch.object(ex, "_verify_order_fill", return_value=("UNRESOLVED", 2, 98, "partial")), \
                patch.object(ex, "_save_daily_state") as save, redirect_stdout(io.StringIO()):
            ex._exit_position("ABC", 98, "SL")
            ex._exit_position("ABC", 98, "SL")
            send.assert_called_once()
            save.assert_called_once()
        self.assertEqual(ex.open_positions["ABC"]["reported_exit_qty"], 2)
        self.assertFalse(ex.can_open_new_trade()[0])
        self.assertEqual(ex.realized_pnl_today, 0)

    def test_restart_blocks_unreconciled_exposure(self):
        with tempfile.TemporaryDirectory() as loc:
            path = Path(loc) / "live.json"
            path.write_text('{"open_positions": {"ABC": {"quantity": 3}}}', encoding="utf-8")
            with patch.object(broker, "LIVE_DAILY_STATE_FILE", path), self.assertRaises(RuntimeError):
                self.executor._load_daily_state()


if __name__ == "__main__":
    unittest.main()
