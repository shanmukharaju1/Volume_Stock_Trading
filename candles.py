"""
Tick -> 1-minute candle builder.

Fixes vs. the inline logic that used to live in stream_tracker.py:
  * Candle volume now starts from the PREVIOUS candle's last cumulative volume,
    so the volume of the first tick of each minute is no longer lost.
  * Minutes with no ticks are emitted as flat zero-volume bars, so "20 bars"
    always means ~20 minutes (important for illiquid stocks).
  * sweep() closes candles on the clock, so a spike on a thinly-traded stock is
    evaluated at the minute boundary instead of whenever its next tick arrives.
  * The first candle seen for a symbol/day is partial (we joined mid-minute),
    so it is discarded instead of being fed to the detector.
  * After a feed gap (>1 minute, e.g. reconnect) the volume that accumulated
    during the gap is NOT credited to one candle (that would fake a spike).
  * Stale/out-of-order ticks and cumulative-volume glitches are ignored.
"""
from datetime import datetime
from typing import Dict, List, Tuple


def _stamp(date: str, minute: int) -> str:
    return f"{date} {minute // 60:02d}:{minute % 60:02d}:00"


class CandleBuilder:
    def __init__(self):
        self.state: Dict[str, dict] = {}
        self.last_emitted: Dict[str, Tuple[str, int]] = {}

    @staticmethod
    def _new(date: str, minute: int, price: float, start_vol: int, partial: bool) -> dict:
        return {
            "date": date, "minute": minute,
            "open": price, "high": price, "low": price, "close": price,
            "start_vol": start_vol, "cum_vol": start_vol,
            "ticks": 0, "partial": partial,
        }

    @staticmethod
    def _apply_tick(st: dict, ltp: float, cum_vol: int):
        if st["ticks"] == 0:
            st["open"] = st["high"] = st["low"] = ltp
        else:
            st["high"] = max(st["high"], ltp)
            st["low"] = min(st["low"], ltp)
        st["close"] = ltp
        st["ticks"] += 1
        st["cum_vol"] = max(st["cum_vol"], cum_vol)  # ignore backwards glitches

    def _finish(self, symbol: str, st: dict):
        if st["partial"]:
            return None
        self.last_emitted[symbol] = (st["date"], st["minute"])
        return {
            "timestamp": _stamp(st["date"], st["minute"]),
            "open": st["open"], "high": st["high"],
            "low": st["low"], "close": st["close"],
            "volume": max(0, st["cum_vol"] - st["start_vol"]),
        }

    def _advance(self, symbol: str, st: dict, date: str, minute: int,
                 price: float, cum_vol: int) -> List[dict]:
        bars: List[dict] = []
        bar = self._finish(symbol, st)
        if bar:
            bars.append(bar)

        last = self.last_emitted.get(symbol)
        if last and last[0] == date and last[1] < minute - 1:
            for m in range(last[1] + 1, minute):
                bars.append({
                    "timestamp": _stamp(date, m),
                    "open": st["close"], "high": st["close"],
                    "low": st["close"], "close": st["close"], "volume": 0,
                })
            self.last_emitted[symbol] = (date, minute - 1)

        consecutive = (minute - st["minute"] == 1)
        start_vol = st["cum_vol"] if consecutive else cum_vol
        self.state[symbol] = self._new(date, minute, price, start_vol, partial=False)
        return bars

    def on_tick(self, symbol: str, ts: datetime, ltp: float, cum_vol: int) -> List[dict]:
        """Feed one tick. Returns the list of completed bars (usually 0 or 1)."""
        date = ts.strftime("%Y-%m-%d")
        minute = ts.hour * 60 + ts.minute
        st = self.state.get(symbol)

        if st is None or st["date"] != date:
            bars = []
            if st is not None:
                bar = self._finish(symbol, st)
                if bar:
                    bars.append(bar)
                self.last_emitted.pop(symbol, None)
            is_market_open_bar = (minute == 9 * 60 + 15 and ts.second <= 15)
            init_vol = 0 if is_market_open_bar else cum_vol
            new = self._new(date, minute, ltp, init_vol, partial=(not is_market_open_bar))
            self._apply_tick(new, ltp, cum_vol)
            self.state[symbol] = new
            return bars

        bars: List[dict] = []
        if minute > st["minute"]:
            bars = self._advance(symbol, st, date, minute, ltp, cum_vol)
            st = self.state[symbol]
        elif minute < st["minute"]:
            return []  # stale / out-of-order tick

        self._apply_tick(st, ltp, cum_vol)
        return bars

    def sweep(self, now: datetime) -> List[Tuple[str, List[dict]]]:
        """Close candles whose minute has passed, even if no new tick arrived."""
        out = []
        date = now.strftime("%Y-%m-%d")
        minute = now.hour * 60 + now.minute
        for symbol, st in list(self.state.items()):
            if st["date"] != date:
                bar = self._finish(symbol, st)
                del self.state[symbol]
                self.last_emitted.pop(symbol, None)
                if bar:
                    out.append((symbol, [bar]))
            elif st["minute"] < minute:
                bars = self._advance(symbol, st, date, minute, st["close"], st["cum_vol"])
                if bars:
                    out.append((symbol, bars))
        return out
