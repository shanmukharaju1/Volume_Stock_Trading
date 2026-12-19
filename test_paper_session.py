"""Offline-only checks for the paper strategy, replay and broker boundaries."""
import asyncio
import csv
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
from rising_leaders import ClosedLeaderboard, rising_signal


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
        stack.enter_context(patch.object(history, "HDFC_HIST_CACHE", self.root / "hdfc_history_cache.pkl"))
        for module in (stream, history, paper_trader):
            stack.enter_context(patch.object(module, "now_ist", lambda: self.now))
        stack.enter_context(patch("requests.sessions.Session.request", side_effect=AssertionError("network")))

    def test_order_costs_match_replay(self):
        trader, pos = self.open_breakout()
        trader.update_price("ABC", 108, "2026-12-17 10:03:00", False)
        trade, = trader.closed_trades
        cost = paper_trader.simulated_fees(pos.entry_price, trade["exit_price"], trade["qty"])
        self.assertAlmostEqual(trade["gross_pnl"] - trade["net_pnl"], cost)
        self.assertGreater(cost, 40)
        self.assertAlmostEqual(paper_trader.PAPER_COSTS.order_cost("BUY", 100), 23.6066226)

    def test_profit_guard_survives_restart(self):
        trader, pos = self.open_breakout()
        trader.update_price("ABC", 108, "2026-12-17 10:03:00", False)
        restored = stream.make_trader(self.root)
        net, capital = restored.realized_net_today, restored.base_capital
        self.assertGreater(net, 500)
        for breadth in (None, .4999, float("nan"), 1.01):
            self.assertFalse(stream.profit_allows_entry(net, capital, breadth))
        self.assertTrue(stream.profit_allows_entry(net, capital, .50))

    def test_profit_guard_uses_current_net_and_scales_with_capital(self):
        allows = stream.profit_allows_entry
        self.assertTrue(allows(499.99, 100000, None))
        self.assertFalse(allows(500, 100000, .49))
        self.assertTrue(allows(500, 100000, .50))
        self.assertFalse(allows(250, 50000, None))
        self.assertTrue(allows(-1000, 100000, None))

    def test_recovery_guard_survives_restart(self):
        trader, pos = self.open_breakout()
        trader.update_price("ABC", 98, "2026-12-17 10:01:00", False)
        restored = stream.make_trader(self.root)
        self.assertEqual(restored.sl_today, 1)
        for breadth in (None, .3499, float("nan")):
            self.assertFalse(stream.recovery_allows_entry(restored.sl_today, breadth))
        self.assertTrue(stream.recovery_allows_entry(restored.sl_today, .35))
        self.assertTrue(stream.recovery_allows_entry(0, .23))

    def test_close_report_includes_stale_and_unmapped_prices(self):
        now = self.now.replace(hour=15, minute=29)
        names = ["A", "B", "C", "D"]
        stream.save_gainer_review(self.root, names, {"A": 100, "B": 100, "C": 100},
                                  {"A": 102, "B": 106, "C": 110, "D": 200},
                                  {"A": now, "B": now, "C": self.now, "D": now}, {"A"}, "2026-12-17")
        with (self.root / "gainers.csv").open(newline="") as file:
            rows = list(csv.DictReader(file))
        self.assertEqual([r["symbol"] for r in rows], ["B", "A", "C", "D"])
        self.assertEqual([r["rank"] for r in rows], ["1", "2", "", ""])
        self.assertEqual([r["traded"] for r in rows], ["0", "1", "0", "0"])

    def test_resolver_rejects_ambiguous_or_missing_equities(self):
        from token_resolver import resolve_universe
        def row(name, token, **extra):
            return dict(dict(exchange="NSE", instrument_segment="EQUITY", symbol_name=name,
                             exch_security_id=token, close_price="100", lot_size="1"), **extra)
        rows = [row("A", "1"), row("B", "2"), row("B", "3"), row("C", "4", exchange="BSE"),
                row("D", "5", close_price="0"), row("E", "6"), row("F", "6")]
        self.assertEqual(resolve_universe("ABCDEF", rows, {}), {"A": "1"})
        self.assertEqual(resolve_universe("ABCDEF", rows, {"B": "2"}), {"A": "1", "B": "2"})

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

    def open_breakout(self, direction="TOP GAINER SURGE"):
        trader = stream.make_trader(self.root)
        stamp = "2026-12-17 10:00:02"
        alert = stream.SpikeAlert("ABC", stamp, 100, 1000, 250, 4, 4, True,
                                  direction, atr_pct=0.4)
        pos = trader.evaluate_entry(alert, 100, stamp)
        self.assertIsNotNone(pos)
        return trader, pos

    def test_half_percent_peak_persists_and_waits_for_hour(self):
        trader, pos = self.open_breakout()
        trader.update_price("ABC", pos.entry_price * 1.005, "2026-12-17 10:30:00", False)
        restored = stream.make_trader(self.root)
        restored.update_price("ABC", 100.25, "2026-12-17 10:59:59", False)
        self.assertIn("ABC", restored.open_positions)
        restored.update_price("ABC", 100.25, "2026-12-17 11:00:00", False)
        self.assertEqual(restored.closed_trades[0]["reason"], "STALL_60M")

    def test_stall_exit_after_restart_uses_actual_quote(self):
        trader, pos = self.open_breakout()
        trader.update_price("ABC", pos.entry_price * 1.01, "2026-12-17 10:30:00", False)
        restored = stream.make_trader(self.root)
        restored.update_price("ABC", 100, "2026-12-17 10:59:59", False)
        self.assertIn("ABC", restored.open_positions)
        restored.update_price("ABC", 99.8, "2026-12-17 11:00:00", False)
        trade, = restored.closed_trades
        self.assertEqual(trade["reason"], "STALL_60M")
        self.assertEqual(trade["exit_price"], round(99.8 * .9995, 2))
        self.assertLess(trade["net_pnl"], 0)

    def test_stall_floor_arms_late_and_keeps_winner_open(self):
        trader, pos = self.open_breakout("GRADUAL CLIMBER")
        trader.update_price("ABC", 100, "2026-12-17 11:00:00", False)
        trader.update_price("ABC", 101.5, "2026-12-17 11:01:00", False)
        trader.update_price("ABC", 100.6, "2026-12-17 11:01:01", False)
        self.assertIn("ABC", trader.open_positions)
        trader.update_price("ABC", pos.entry_price * 1.0035, "2026-12-17 11:02:00", False)
        self.assertEqual(trader.closed_trades[0]["reason"], "STALL_60M")

    def test_stall_preserves_stop_loss_count(self):
        trader, pos = self.open_breakout()
        trader.update_price("ABC", 101.5, "2026-12-17 10:32:00", False)
        trader.update_price("ABC", 98, "2026-12-17 11:02:00", False)
        self.assertEqual(trader.sl_today, 1)
        self.assertTrue(trader.closed_trades[0]["reason"].startswith("ATR_SL"))

    def test_stall_preserves_stronger_decay_after_restart(self):
        trader, pos = self.open_breakout()
        trader.update_price("ABC", 101.5, "2026-12-17 10:15:00", False)
        pos.bars_held = 60
        trader.update_price("ABC", 102.5, "2026-12-17 11:05:00", False)
        restored = stream.make_trader(self.root)
        restored.update_price("ABC", 101, "2026-12-17 11:06:00", False)
        self.assertIn("DECAY", restored.closed_trades[0]["reason"])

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

    def test_rising_entry_from_stream(self):
        self.run_rising_stream()

    def test_block_red_confirmation_despite_higher_close(self):
        self.run_rising_stream(red=True)

    def test_wide_confirmation_budget(self):
        self.run_rising_stream(wide=True)

    def run_rising_stream(self, red=False, wide=False):
        # Eleven gainers ahead of DEMO at 09:31. Only five ahead after its breakout.
        symbols = {f"S{i}": str(i) for i in range(40)}
        symbols["DEMO"] = symbols.pop("S0")
        tokens = {v: k for k, v in symbols.items()}

        def warm(names, previous_closes):
            previous_closes.update(dict.fromkeys(names, 100))
            return {}

        def ticks(raw):
            i = int(raw)
            price = 100 + 0.08 * i if i <= 20 else 103.3 + (i - 21) * 0.1
            volume = 120000 + 12000 * i + (80000 if i >= 21 else 0)
            if i == 22 and red:
                yield "0", price + 0.05, volume - 100
            elif i == 22 and wide:
                yield "0", price - 1.0, volume - 100
            else:
                yield "0", price - 0.05, volume - 100
            yield "0", price, volume
            for j in range(1, 40):
                yield str(j), 105 if j <= 5 else 102.5 if j <= 11 else 99, 120000 + 12000 * i

        class Feed:
            index = -1

            async def __aenter__(sock):
                return sock

            async def __aexit__(sock, *args):
                pass

            async def send(sock, msg):
                self.assertIn("subscribe", json.loads(msg))

            async def recv(sock):
                sock.index += 1
                await asyncio.sleep(.35 if sock.index >= 24 else .005)
                if sock.index >= 24:
                    self.now = self.now.replace(hour=15, minute=30)
                    return "{}"
                self.now = self.now.replace(hour=9, minute=15 + sock.index, second=2)
                return str(sock.index).encode()

        stream.trader = stream.make_trader(self.root)
        with patch.multiple(stream, preload_intraday_history=warm,
                            load_token_map=lambda: (symbols, tokens), decode_hdfc_binary_ticks=ticks), \
                patch.object(stream.websockets, "connect", return_value=Feed()):
            asyncio.run(asyncio.wait_for(stream.stream_and_track(), 6))
        if red:
            self.assertEqual(stream.trader.trades_today, 0)
            self.assertFalse((self.root / "rising_entries.csv").exists())
            return
        self.assertEqual(stream.trader.trades_today, 1)
        trade = stream.trader.closed_trades[0]
        self.assertEqual(trade["qty"], int((24875 if wide else 49750) // trade["entry_price"]))
        record = (self.root / "rising_entries.csv").read_text(encoding="utf-8")
        self.assertIn("DEMO,2026-12-17 09:36:00,2026-12-17 09:37:00,2026-12-17 09:38:02,12,6,6,0.3", record)

    def test_1014_start_can_buy_after_confirmed_breakout(self):
        # First quote is partial. The next six completed bars end at 10:20.
        ticks = [(10, 14, 102, 100000), (10, 15, 100, 101000), (10, 15, 102, 250000)]
        ticks += [(10, 15 + i, 102 + .2 * i, 250000 + i * 10000) for i in range(1, 5)]
        ticks += [(10, 20, 103.1, 365000), (10, 20, 103.3, 370000),
                  (10, 21, 103.35, 375000), (10, 21, 103.45, 380000),
                  (10, 22, 103.50, 385000), (15, 29, 104, 390000)]
        log = self.simulate(ticks)
        self.assertEqual(stream.trader.trades_today, 1)
        self.assertIn("2026-12-17 10:22:02", log)
        bars = history._load_local_bar_store()["ABC"]
        self.assertEqual(min(bars), "2026-12-17 10:15:00")

    def test_late_weak_trend_stays_out(self):
        # Large volume alone is insufficient when the slow EMA is below VWAP.
        ticks = [(10, 14, 100, 100000)]
        ticks += [(10, 15 + i, 100 + .2 * i, 120000 + i * 20000) for i in range(5)]
        ticks += [(10, 20, 103.1, 320000), (10, 20, 103.3, 340000),
                  (10, 21, 103.35, 350000), (10, 21, 103.45, 360000),
                  (10, 22, 103.50, 365000)]
        self.simulate(ticks)
        self.assertEqual(stream.trader.trades_today, 0)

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


class ConfirmationTests(unittest.TestCase):
    def test_paper_default(self):
        import importlib.util
        for args in ([], ["--paper"], ["--paper", "--rising"]):
            spec = importlib.util.spec_from_file_location("tracker_trial", stream.__file__)
            module = importlib.util.module_from_spec(spec)
            with patch.object(sys, "argv", ["stream_tracker.py", *args]):
                spec.loader.exec_module(module)
            self.assertTrue(module.PAPER_SESSION)
            self.assertFalse(module.RECORD_ONLY)
            self.assertFalse(module.LIVE_MODE)

    def test_late_history_windows(self):
        end = 11 * 60
        for direction, count in (("TOP GAINER SURGE", 6), ("GRADUAL CLIMBER", 11),
                                 ("PM WASHOUT RECLAIM", 15)):
            with self.subTest(direction=direction):
                minutes = set(range(end - count + 1, end + 1))
                ready = stream.has_entry_history
                self.assertTrue(ready(minutes, end, direction, late=True))
                self.assertFalse(ready(minutes, end, direction, late=False))
                self.assertFalse(ready(minutes, end, direction, late=True, confirmed=True))
                minutes.add(end + 1)
                self.assertTrue(ready(minutes, end + 1, direction, late=True, confirmed=True))
                minutes.remove(end - 2)
                minutes.add(555)
                self.assertFalse(ready(minutes, end + 1, direction, late=True, confirmed=True))
                minutes.update(range(end + 2, end + count + 3))
                self.assertTrue(ready(minutes, end + count + 2, direction, late=True, confirmed=True))

    def test_late_cannot_recreate_opening_gap(self):
        self.assertFalse(stream.has_entry_history({615}, 615, "OPENING GAP SURGE", late=True))
        self.assertTrue(stream.has_entry_history({555}, 555, "OPENING GAP SURGE", late=False))

    def test_breakout_boundaries(self):
        bar = dict(open=99.5, close=100, low=99, high=101, timestamp="2026-12-17 10:01:00")
        def scale(**changes):
            return stream.breakout_scale("2026-12-17 10:00:00", 100, 1, {**bar, **changes})
        self.assertEqual(scale(), 1)
        self.assertEqual(scale(high=101.01), 0.5)
        self.assertEqual(scale(open=100), 0)
        self.assertEqual(scale(open=100.01), 0)
        self.assertEqual(scale(close=99.95), 0)
        self.assertEqual(scale(low=float("nan")), 0)
        self.assertEqual(scale(timestamp="2026-12-17 10:02:00"), 0)


class RankTests(unittest.TestCase):
    def setUp(self):
        self.a = "2026-12-17 09:31:00"
        self.b = "2026-12-17 09:36:00"
        self.c = "2026-12-17 09:37:00"
        self.ranks = {self.a: {"A": 14}, self.b: {"A": 9}, self.c: {"A": 8}}

    def signal(self, breadth=.35, entries=0, first=None, confirmation=None):
        return rising_signal("A", self.b, confirmation or self.c, self.ranks,
                             first or {}, breadth, entries)

    def test_only_first_trade_in_weak_breadth(self):
        self.assertIsNotNone(self.signal(.20))
        self.assertIsNone(self.signal(.199))
        self.assertIsNone(self.signal(.50))
        self.assertIsNone(self.signal(entries=1))

    def test_no_future_rank_leakage(self):
        self.assertEqual(self.signal(), self.signal(first={"A": "2026-12-17 09:38:00"}))
        self.assertIsNone(self.signal(first={"A": self.a}))
        self.assertIsNone(self.signal(first={"A": self.c}))

    def test_needs_rank_jump_and_consecutive_confirmation(self):
        self.assertIsNone(self.signal(confirmation="2026-12-17 09:38:00"))
        for stamp, invalid in [(self.a, 13), (self.b, 5), (self.c, 16), (self.c, 5), (self.a, None)]:
            with patch.dict(self.ranks[stamp], A=invalid):
                self.assertIsNone(self.signal())

    def test_freeze_and_coverage(self):
        board = ClosedLeaderboard(["A", "B", "C", "D", "E"])
        for name in ("A", "B", "C"):
            board.add(self.a, name, 101, 100, 20_000_000)
        board.finalize(self.a)
        self.assertNotIn(self.a, board.ranks)
        for name in ("E", "D", "C", "B", "A"):
            board.add(self.b, name, 102, 100, 5_000_000 if name == "E" else 20_000_000)
        board.finalize(self.b)
        board.add(self.b, "E", 115, 100, 40_000_000)
        board.finalize(self.c)
        self.assertEqual(board.ranks[self.b], {"A": 1, "B": 2, "C": 3, "D": 4})


class ReplayTests(unittest.TestCase):
    def test_late_capture_excluded_from_full_session_replay(self):
        bars = [dict(volume=1)] * 375
        scores, issue = replay.compare_day({"ABC": bars}, {"ABC": [None] + bars[1:]}, "2026-12-17")
        self.assertEqual(scores, {})
        self.assertIn("opening bars", issue)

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
        self.assertEqual(reduced, simulate("rising", 0))

    def test_stall_boundaries(self):
        floor = paper_trader.stalled_breakout_floor
        self.assertEqual(floor(100, 101, 59), 0)
        self.assertEqual(floor(100, 100.49, 60), 0)
        self.assertAlmostEqual(floor(100, 100.5, 60), 100.35)
        self.assertAlmostEqual(floor(100, 101, 60), 100.35)
        self.assertAlmostEqual(floor(100, 101.99, 61), 100.35)
        self.assertEqual(floor(100, 102, 60), 0)

    def test_profit_replay_preserves_previous_rule_for_comparison(self):
        bars = [dict(open=100.5, high=100.6, low=100.2, close=100.4, volume=10) for _ in replay.CLOCK]
        def simulate(rule):
            return replay.simulate_exit(bars, 0, 100, 100, .5, 2000, rule, True, 0)
        self.assertEqual(simulate("recovery")[3], "EOD")
        self.assertEqual(simulate("profit")[::3], (60, "STALL_60M"))
        bars[60].update(open=98, low=97)
        self.assertEqual(simulate("profit")[1::2], (98, "SL"))

    def test_daily_results_count_flats_and_drawdown_from_start(self):
        self.assertEqual(replay.daily_summary([-50, 0, 100, -30, -40, 20]), (2, 3, 1, 0, 70))

    def test_stall_replay_uses_prior_peak_and_handles_gaps(self):
        bars = [dict(open=100.5, high=100.8, low=100.2, close=100.4, volume=10) for _ in replay.CLOCK]
        bars[60]["high"] = 101.5
        def simulate(rule="retention", atr=0.5, room=2000):
            return replay.simulate_exit(bars, 0, 100, 100, atr, room, rule, True, 0)
        self.assertEqual(simulate("confirmed")[3], "EOD")
        self.assertEqual(simulate(atr=-101), simulate("confirmed", atr=-101))
        self.assertEqual(simulate(atr=-.9)[3], "gap_timer")
        i, price, peak, why = simulate()
        self.assertEqual((i, peak, why), (61, 101.5, "STALL_60M"))
        self.assertAlmostEqual(price, 100.35)
        bars[61].update(open=99.5, low=99.4)
        self.assertEqual(simulate()[1::2], (99.5, "STALL_60M"))
        self.assertEqual(simulate(room=40)[1::2], (99.5, "MAX_LOSS"))
        bars[61].update(open=98, low=97)
        self.assertEqual(simulate()[1::2], (98, "SL"))

    def test_retention_audit_counts_losses_after_fees(self):
        trades = [dict(peak_price=peak, buy_price=100, qty=10, pnl=pnl, fee=1.5, reason=reason)
                  for peak, pnl, reason in [(101, 1, "STALL_60M"), (100.9, -8, "SL"), (102, 4, "BE")]]
        self.assertEqual(replay.retention_stats(trades), (2, 1, 1))

    def test_first_five_bars_only(self):
        trades = [dict(reason=reason, buy_ts="2026-12-17 09:59:00", exit_ts="2026-12-17 " + stamp,
                       buy_price=100, qty=10, pnl=-10, fee=1.54)
                  for stamp, reason in [("09:59:00", "SL"), ("10:03:00", "SL"),
                                        ("10:04:00", "SL"), ("10:00:00", "EOD")]]
        self.assertEqual(replay.early_stop_stats(trades), (2, -23.08))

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
