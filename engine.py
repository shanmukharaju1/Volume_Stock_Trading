from dataclasses import dataclass
from datetime import datetime, timedelta
from math import isfinite
from statistics import median
from typing import Optional, Dict, List


@dataclass
class SpikeAlert:
    symbol: str
    timestamp: str
    current_price: float
    current_volume: int
    avg_volume: float
    rvol: float
    price_change_pct: float
    is_range_breakout: bool
    direction: str
    buy_ratio: float = 0.5
    base_high: float = 0.0
    base_low: float = 0.0
    avg_bar_range: float = 0.0
    atr_pct: float = 0.0
    is_early_gap: bool = False
    early_sl_pct: float = 0.55
    confirmation_scale: float = 1.0
    is_top_gainer: bool = False
    is_top_loser: bool = False
    is_short_orl: bool = False
    is_pm_wash: bool = False
    is_vrev: bool = False
    is_stair: bool = False
    is_exc: bool = False
    ranked_at_sig: bool = False
    trigger_stamp: str = ""
    atr_pct_override: float = 0.0


def breakout_scale(trigger_time: str, trigger_close: float, atr_pct: float, bar: dict) -> float:
    """Budget fraction for TOP and VOL. Use the ATR known at the trigger close."""
    if datetime.fromisoformat(bar["timestamp"]) != datetime.fromisoformat(trigger_time) + timedelta(minutes=1):
        return 0.0
    op, high, low, close = (float(bar[k]) for k in ("open", "high", "low", "close"))
    if not all(isfinite(v) and v > 0 for v in (op, high, low, close, trigger_close, atr_pct)):
        return 0.0
    if not low <= op < close <= high or close < trigger_close:
        return 0.0
    return 0.5 if high - low > 2 * atr_pct * trigger_close / 100 else 1.0


def classify_candle_volume(open_p: float, high_p: float, low_p: float, close_p: float, volume: int):
    candle_range = high_p - low_p
    if candle_range <= 0:
        return int(volume * 0.5), int(volume * 0.5), 0.5

    clv = ((close_p - low_p) - (high_p - close_p)) / candle_range
    buy_ratio = (clv + 1.0) / 2.0
    est_buy_vol = int(volume * buy_ratio)
    est_sell_vol = volume - est_buy_vol
    return est_buy_vol, est_sell_vol, round(buy_ratio, 2)


def _date_of(ts: str) -> str:
    return ts.split()[0] if " " in ts else "LIVE"


def _minute_of(ts: str) -> str:
    return ts.split()[-1][:5]


class VolumeSpikeDetector:
    def __init__(
        self,
        window: int = 20,
        rvol_threshold: float = 3.5,
        min_turnover_inr: float = 2500000.0,
        max_base_range_pct: float = 2.0,
        opening_drive_max_range_pct: float = 6.0,
        opening_drive_rvol_mult: float = 1.25,
        cooldown_bars: int = 45,
        min_baseline_turnover_inr: float = 200000.0,
        min_same_minute_samples: int = 3,
        max_history: int = 3000,
        require_same_session_base: bool = True,
        max_intraday_gain_pct: float = 11.0,  # Do not chase stocks already up >11% on the day
        max_bar_gain_pct: float = 3.0,        # Do not chase 1-minute blow-off candles >3%
    ):
        self.window = window
        self.rvol_threshold = rvol_threshold
        self.min_turnover_inr = min_turnover_inr
        self.max_base_range_pct = max_base_range_pct
        self.opening_drive_max_range_pct = opening_drive_max_range_pct
        self.opening_drive_rvol_mult = opening_drive_rvol_mult
        self.cooldown_bars = cooldown_bars
        self.min_baseline_turnover_inr = min_baseline_turnover_inr
        self.min_same_minute_samples = min_same_minute_samples
        self.max_history = max_history
        self.require_same_session_base = require_same_session_base
        self.max_intraday_gain_pct = max_intraday_gain_pct
        self.max_bar_gain_pct = max_bar_gain_pct

        self.stock_history: Dict[str, List[dict]] = {}
        self.bar_counter: Dict[str, int] = {}
        self.last_alert_bar_index: Dict[str, int] = {}
        self.session_state: Dict[str, dict] = {}

    def _update_session_metrics(self, symbol: str, bar: dict):
        high_p = bar["high"]
        low_p = bar["low"]
        close_p = bar["close"]
        vol = bar["volume"]
        bar_date = _date_of(bar["timestamp"])
        typical_price = (high_p + low_p + close_p) / 3.0

        sess = self.session_state.get(symbol)
        if not sess or sess["date"] != bar_date:
            sess = {
                "date": bar_date,
                "day_open": bar["open"],
                "day_high": high_p,
                "cum_pv": typical_price * vol,
                "cum_vol": vol,
            }
            self.session_state[symbol] = sess
            session_high_before = high_p
        else:
            session_high_before = sess["day_high"]
            if high_p > sess["day_high"]:
                sess["day_high"] = high_p
            sess["cum_pv"] += typical_price * vol
            sess["cum_vol"] += vol

        vwap = (sess["cum_pv"] / sess["cum_vol"]) if sess["cum_vol"] > 0 else close_p
        return session_high_before, vwap

    def seed_history(self, symbol: str, bars: List[dict]):
        self.stock_history[symbol] = []
        self.session_state.pop(symbol, None)
        self.last_alert_bar_index.pop(symbol, None)
        self.bar_counter[symbol] = 0
        for b in bars:
            self._update_session_metrics(symbol, b)
            self.stock_history[symbol].append(b)
            self.bar_counter[symbol] += 1
        hist = self.stock_history[symbol]
        if len(hist) > self.max_history:
            del hist[: len(hist) - self.max_history]

    def update_bar(self, symbol: str, bar: dict) -> Optional[SpikeAlert]:
        open_p = bar["open"]
        high_p = bar["high"]
        low_p = bar["low"]
        close_p = bar["close"]
        vol = bar["volume"]
        ts = bar["timestamp"]
        bar_date = _date_of(ts)
        bar_minute = _minute_of(ts)

        session_high_before, vwap = self._update_session_metrics(symbol, bar)

        # Reject 1-minute exhaustion blow-offs > 3%
        bar_gain = ((close_p - open_p) / open_p) * 100.0 if open_p > 0 else 0.0
        if bar_gain > self.max_bar_gain_pct:
            return None

        # Reject stocks already extended > 11% on the day
        day_open = self.session_state.get(symbol, {}).get("day_open", open_p)
        if day_open > 0 and ((close_p - day_open) / day_open) * 100.0 > self.max_intraday_gain_pct:
            return None

        history = self.stock_history.setdefault(symbol, [])
        history.append(bar)
        self.bar_counter[symbol] = self.bar_counter.get(symbol, 0) + 1
        current_idx = self.bar_counter[symbol]
        if len(history) > self.max_history:
            del history[: len(history) - self.max_history]

        if len(history) < self.window + 1:
            return None

        last_alert_idx = self.last_alert_bar_index.get(symbol, -10**9)
        if (current_idx - last_alert_idx) < self.cooldown_bars:
            return None

        if vol * close_p < self.min_turnover_inr:
            return None

        is_opening_drive_window = "09:18" <= bar_minute <= "09:45"
        raw_lookback = history[-self.window - 1: -1]
        same_day_bars = [b for b in raw_lookback if _date_of(b["timestamp"]) == bar_date]

        if is_opening_drive_window:
            if len(same_day_bars) < 3:
                return None
            rolling_bars = same_day_bars
            allowed_base_pct = self.opening_drive_max_range_pct
            required_rvol = self.rvol_threshold * self.opening_drive_rvol_mult
        else:
            if self.require_same_session_base and len(same_day_bars) < self.window:
                return None
            rolling_bars = raw_lookback
            allowed_base_pct = self.max_base_range_pct
            required_rvol = self.rvol_threshold

        avg_bar_range = sum(b["high"] - b["low"] for b in rolling_bars) / len(rolling_bars) if rolling_bars else 0.0

        same_minute_vols = [
            b["volume"] for b in history[:-1]
            if b["volume"] > 0
            and _date_of(b["timestamp"]) != bar_date
            and _minute_of(b["timestamp"]) == bar_minute
        ]
        if len(same_minute_vols) >= self.min_same_minute_samples:
            avg_volume = float(median(same_minute_vols))
        else:
            avg_volume = sum(b["volume"] for b in rolling_bars) / len(rolling_bars)

        if avg_volume <= 0 or avg_volume * close_p < self.min_baseline_turnover_inr:
            return None

        rvol = vol / avg_volume
        if rvol < required_rvol:
            return None

        base_high = max(b["high"] for b in rolling_bars)
        base_low = min(b["low"] for b in rolling_bars)
        if base_low <= 0:
            return None
        base_width_pct = ((base_high - base_low) / base_low) * 100.0
        if base_width_pct > allowed_base_pct:
            return None

        is_breakout = (
            close_p > base_high
            and close_p > vwap
            and close_p >= (session_high_before * 0.995)
        )

        _, _, buy_ratio = classify_candle_volume(open_p, high_p, low_p, close_p, vol)
        if buy_ratio < 0.65:
            return None

        if is_breakout:
            self.last_alert_bar_index[symbol] = current_idx
            price_change = ((close_p - open_p) / open_p) * 100.0 if open_p else 0.0
            direction_label = "BULLISH OPENING DRIVE" if is_opening_drive_window else "BULLISH BREAKOUT"
            return SpikeAlert(
                symbol=symbol,
                timestamp=ts,
                current_price=close_p,
                current_volume=vol,
                avg_volume=avg_volume,
                rvol=round(rvol, 2),
                price_change_pct=round(price_change, 2),
                is_range_breakout=True,
                direction=direction_label,
                buy_ratio=buy_ratio,
                base_high=base_high,
                base_low=base_low,
                avg_bar_range=avg_bar_range,
            )

        return None