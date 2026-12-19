"""Offline regression checks. No broker credentials, orders or network required."""
import asyncio
from contextlib import redirect_stdout
from datetime import datetime, timedelta
import io
import json
from pathlib import Path
import struct
import sys
import tempfile
import unittest
from unittest.mock import patch

from candles import CandleBuilder
import historical_loader as h
import backtest_ranked as bt

START = datetime(2026, 12, 16, 9, 15)


class InvestRightTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = self.root / "hdfc_history_cache.pkl"
        self.override(h, "HDFC_HIST_CACHE", self.db)
        self.override(h, "_PENDING", [])
        self.builder = CandleBuilder()

    def override(self, obj, key, value):
        ctx = patch.object(obj, key, value)
        ctx.start()
        self.addCleanup(ctx.stop)

    def test_full_session_close_and_coverage(self):
        for i in range(375):
            ts = START + timedelta(minutes=i)
            bars = self.builder.on_tick("ABC", ts, 100, i*10+4)
            self.builder.on_tick("ABC", ts+timedelta(seconds=30), 101, i*10+10)
            h.append_live_bars("ABC", bars)
        end = START + timedelta(minutes=375)
        self.assertFalse(self.builder.on_tick("ABC", end, 99, 9000))
        for sym, bars in self.builder.sweep(end):
            h.append_live_bars(sym, bars)
        self.assertFalse(self.builder.sweep(end))
        h.flush_hdfc_cache()
        with redirect_stdout(io.StringIO()) as out:
            data = h.load_hdfc_backtest_data()
            h.report_coverage(["ABC","DEF"], "2026-12-16")
        self.assertIn("observed 375/750", out.getvalue())
        self.assertEqual(len(data["ABC"]), 375)
        last = data["ABC"][-1]
        self.assertEqual(last["timestamp"], "2026-12-16 15:29:00")
        self.assertEqual([last[k] for k in ("open","high","low","close","volume","ticks")], [100,101,100,101,10,2])
        self.assertTrue(all(b["source"] == h.SOURCE for b in data["ABC"]))
        h.append_live_bars("ABC", [dict(last,volume=500)])
        h.flush_hdfc_cache()
        self.assertEqual(h._load_local_bar_store()["ABC"][last["timestamp"]]["volume"], 10)

    def test_unknown_data_cannot_enter(self):
        legacy = self.root / "hdfc_history_cache.pkl"
        legacy.write_bytes(b"untagged")
        with self.assertRaises(SystemExit):
            h.load_hdfc_backtest_data()
        self.assertEqual(legacy.read_bytes(), b"untagged")
        for bar in [{}, {"source":"unverified", "ticks":3}, {"source":h.SOURCE,"ticks":0}]:
            with self.assertRaises(ValueError):
                h.append_live_bars("ABC",[bar])
        self.assertFalse((self.root / "investright_1m.sqlite3").exists())

    def test_no_synthetic_bars_or_volume_spike(self):
        b = self.builder
        b.on_tick("ABC",START,100,100)
        self.assertEqual(len(b.sweep(START+timedelta(minutes=1))),1)
        self.assertFalse(b.sweep(START+timedelta(minutes=2)))
        self.assertFalse(b.on_tick("ABC",START+timedelta(minutes=2),101,750))
        self.assertFalse(b.on_tick("ABC",START+timedelta(minutes=3),101,755))
        self.assertEqual(b.sweep(START+timedelta(minutes=4))[0][1][0]["volume"],5)

    def test_disconnected_partial(self):
        b = self.builder
        b.on_tick("ABC",START,100,100)
        self.assertFalse(b.disconnect(["ABC"],START+timedelta(seconds=35)))
        b.on_tick("ABC",START+timedelta(seconds=55),101,800)
        self.assertFalse(b.on_tick("ABC", START+timedelta(minutes=1),101,805))
        self.assertEqual(b.disconnect(["ABC"],START+timedelta(minutes=2))[0][1][0]["volume"],5)

    def test_reference_is_not_a_bar(self):
        refs = {}
        self.override(h, "get_hdfc_official_prev_closes", lambda syms: {"ABC":10.0})
        with redirect_stdout(io.StringIO()):
            self.assertEqual(h.preload_intraday_history(["ABC"], previous_closes=refs), {})
        self.assertEqual(refs, {"ABC":10.0})

    def test_pull_stops_before_network(self):
        mapping = self.root / "token_map.json"
        mapping.write_text('{"ABC":"1"}')
        self.override(bt, "TOKEN_MAP_FILE", mapping)
        with patch.object(sys, "argv", ["bt", "all", "--pull-today", "--refresh"]), patch.object(h.requests, "get") as get:
            with self.assertRaisesRegex(SystemExit, "record-only"):
                bt.main()
            get.assert_not_called()

    def test_websocket_capture(self):
        import importlib.util
        spec = importlib.util.spec_from_file_location("test_stream", Path(__file__).with_name("stream_tracker.py"))
        stream = importlib.util.module_from_spec(spec)
        with patch.object(sys, "argv", ["stream_tracker.py","--record-only"]):
            spec.loader.exec_module(stream)
        self.assertIsNone(stream.trader)
        self.override(stream, "get_access_token", lambda: "offline")
        self.override(stream, "load_token_map", lambda: ({"ABC":"1"},{"1":"ABC"}))
        self.override(stream, "_MBP_SCHEMA_SAVED", True)
        now = [START]
        self.override(stream, "now_ist", lambda: now[0])

        class Socket:
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                pass
            async def send(self, msg):
                assert json.loads(msg)["subscribe"][0]["scripId"] == "NSE_1"
            async def recv(self):
                await asyncio.sleep(.01)
                if now[0] == START:
                    now[0] += timedelta(seconds=1)
                    quote = b"\x09" + struct.pack("<d",100) + b"\x48\x0a"
                    env = b"\x08\x01\x12" + bytes([len(quote)]) + quote
                    return b"\x0a" + bytes([len(env)]) + env
                if now[0].minute == 15:
                    now[0] = START + timedelta(minutes=1)
                    return '{"scripId":"NSE_1","ltp":102,"volume":12}'
                now[0] = START + timedelta(minutes=375)
                return '{"type":"heartbeat"}'

        def connect(url, **kwargs):
            self.assertTrue(url.startswith("wss://developer.hdfcsec.com/"))
            return Socket()
        self.override(stream.websockets,"connect",connect)
        with redirect_stdout(io.StringIO()), patch.object(h.requests,"get") as get:
            asyncio.run(asyncio.wait_for(stream.stream_and_track(), timeout=4))
            get.assert_not_called()
        bars = h._load_local_bar_store()["ABC"]
        self.assertEqual([b["volume"] for b in bars.values()], [10,2])


if __name__ == "__main__":
    unittest.main()
