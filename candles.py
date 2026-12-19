"""One-minute candles from observed InvestRight quotes, using IST receipt times."""
from datetime import datetime
import math


class CandleBuilder:
    def __init__(self):
        self.state: dict[str, dict] = {}

    @staticmethod
    def _new(date, minute, start_vol, partial):
        return dict(date=date, minute=minute, start_vol=start_vol, cum_vol=start_vol,
                    ticks=0, partial=partial)

    @staticmethod
    def _finish(st):
        if st["partial"] or not st["ticks"]:
            return []
        m = st["minute"]
        return [{
            "timestamp": f"{st['date']} {m // 60:02d}:{m % 60:02d}:00",
            "open": st["open"], "high": st["high"], "low": st["low"], "close": st["close"],
            "volume": max(0, int(st["cum_vol"]) - int(st["start_vol"])), "ticks": st["ticks"],
            "source": "HDFC_INVESTRIGHT_WS",
        }]

    def _advance(self, symbol, st, minute):
        bars = self._finish(st)
        # Never invent a flat candle. After a silent minute, re-establish the
        # cumulative-volume baseline before publishing another minute.
        partial = minute != st["minute"] + 1 or not st["ticks"]
        self.state[symbol] = self._new(st["date"], minute, st["cum_vol"], partial)
        return bars

    def on_tick(self, symbol: str, ts: datetime, ltp: float, cum_vol: int) -> list[dict]:
        date = ts.date().isoformat()
        minute = ts.hour * 60 + ts.minute
        if not (555 <= minute < 930 and math.isfinite(ltp) and ltp > 0 and cum_vol >= 0):
            return []
        st = self.state.get(symbol)
        bars = []
        if st and (date, minute) < (st["date"], st["minute"]):
            return []
        if not st or st["date"] != date:
            if st:
                bars = self._finish(st)
            opening = minute == 555 and ts.second <= 15
            st = self.state[symbol] = self._new(date, minute, 0 if opening else cum_vol, not opening)
        elif minute > st["minute"]:
            bars = self._advance(symbol, st, minute)
            st = self.state[symbol]
        if cum_vol < st["cum_vol"]:
            return bars
        if not st["ticks"]:
            st["open"] = st["high"] = st["low"] = ltp
        st["high"] = max(st["high"], ltp)
        st["low"] = min(st["low"], ltp)
        st["close"] = ltp
        st["ticks"] += 1
        st["cum_vol"] = cum_vol
        return bars

    def sweep(self, now: datetime) -> list[tuple[str, list[dict]]]:
        """Finalize completed minutes even if the last tick precedes the close."""
        date = now.date().isoformat()
        minute = now.hour * 60 + now.minute
        out = []
        for symbol, st in list(self.state.items()):
            if st["date"] < date or (st["date"] == date and minute >= 930):
                bars = self._finish(self.state.pop(symbol))
            elif st["date"] == date and st["minute"] < minute:
                bars = self._advance(symbol, st, minute)
            else:
                continue
            if bars:
                out.append((symbol, bars))
        return out

    def disconnect(self, symbols, now):
        """Keep finished minutes but discard a minute interrupted by a disconnect."""
        out = []
        for symbol in symbols:
            st = self.state.pop(symbol, None)
            if st and (st["date"], st["minute"]) < (now.date().isoformat(), now.hour * 60 + now.minute):
                bars = self._finish(st)
                if bars:
                    out.append((symbol, bars))
        return out
