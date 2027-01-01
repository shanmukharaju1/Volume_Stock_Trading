"""InvestRight tracker. Use --paper for a guarded, dated paper journal."""
from pathlib import Path
from datetime import datetime, timedelta
import tempfile
import csv
import os
import time
_last_hb_mono = 0.0
import json
import sys
import math
import struct
import asyncio
import inspect
import traceback
from collections import deque
from datetime import time as dtime

import websockets

from config import BASE_DIR, API_KEY, get_access_token, now_ist
from engine import VolumeSpikeDetector, SpikeAlert, breakout_scale
from paper_trader import (PaperTrader, CSV_HEADER, DEFAULT_STATE_FILE, first_top_budget,
                          stalled_breakout_floor, PAPER_COSTS, recovery_allows_entry, RECOVERY_BREADTH,
                          profit_allows_entry, PROFIT_BREADTH, STALL_PEAK_FRACTION)
from historical_loader import preload_intraday_history, append_live_bars, flush_hdfc_cache
from candles import CandleBuilder
from rising_leaders import ClosedLeaderboard
from catalyst_engine import CatalystEngine, StairTracker, STAIR_MIN_BREADTH_PCT

# --- EXECUTION ENGINE CONFIGURATION ---
LIVE_MODE = True
MAX_SLOTS = 1  # Hold at most 1 stock at a time
BASE_CAPITAL = 100000.0
COMPOUND_EQUITY = False
DEPLOYABLE_CAPITAL_PCT = 0.995  # 99.5% slot sizing (C1_maxTrd4)
DAILY_LOSS_PCT = 3.5            # 3.5% dynamic daily loss halt (mode=ALL_HTF_3.5)
UNTHROTTLED_SLOT = True         # Deploy full slot on Trade #1 regardless of ATR stop width
RECYCLE_INTRADAY_PROFIT = False  # Add realized intraday profit to subsequent same-day slots
SLOT_AMOUNT = BASE_CAPITAL * DEPLOYABLE_CAPITAL_PCT
MAX_TRADES_PER_DAY = 4
MAX_SL_PER_DAY = 2
MAX_DAILY_LOSS_INR = BASE_CAPITAL * (DAILY_LOSS_PCT / 100.0)
DAILY_PROFIT_LOCK_INR = 0.0
GIVEBACK_GUARD_PCT = 2.0        # Halt after SL if prior realized daily net >= +2.0% (+₹2,000)
WEAK_BREADTH_EXC_ENABLED = True
WEAK_BREADTH_EXC_MIN_CUSHION_PCT = 1.5   # Require >= +1.5% (+₹1,500) realized net before [EXC]
WEAK_BREADTH_EXC_MIN_BREADTH = 0.35      # Allow [EXC] when breadth is 35%..49.9%
WEAK_BREADTH_EXC_SLOT_MULT = 1.0         # Full ₹99,500 slot (B1/N3)
PER_TRADE_TP_PCT = 7.5

# Combo A Strategy Thresholds (09:16 Gap <= +9.0% + 09:42-12:30 Staircase)
ENABLE_OPENING_GAP = False
ENABLE_GAP_0916 = False
GAP_0916_MAX_DAY_GAIN_PCT = 9.0
MIN_MARKET_BREADTH_PCT = 0.50
EARLY_MIN_MARKET_BREADTH_PCT = 0.45
ENABLE_PM_WASH_REV = True
WASH_START = dtime(13, 30)
WASH_CUTOFF = dtime(14, 25)
WASH_MIN_BREADTH_PCT = 0.15
ENABLE_HTF_SLEEVE = True
HTF_MAX_BREADTH_PCT = 0.40          # Activate [HTF] on red-tape breadth < 40%
HTF_MAX_RANK = 3                    # Live Top-3 gainer at breakout bar (turn >= ₹3Cr)
HTF_RANK_MIN_TURN_INR = 30000000.0  # ₹3Cr turnover floor for live HTF rank table
HTF_MIN_IMPULSE_PCT = 5.0
HTF_MIN_IMPULSE_TURN_INR = 50000000.0
HTF_MIN_BRK_TURN_INR = 100000000.0
HTF_MAX_PULLBACK_PCT = 3.0
HTF_VWAP_TOL = 0.997
HTF_MIN_BASE_BARS = 10
HTF_MAX_BASE_BARS = 60
HTF_CUTOFF = dtime(12, 0)
HTF_MIN_DAY_GAIN_PCT = 5.0
HTF_MAX_DAY_GAIN_PCT = 13.5
HTF_RISK_INR = 2500.0               # Risk-sized cap (₹2,500 / 2.5% -> ₹99,500 slot)
HTF_POST_SL_RISK_INR = 2500.0        # Post-SL HTF risk cap (mode=ALL_HTF_3.5)
HTF_ENABLE_POST_BASE_NON_GREEN = True
FULL_CONFIRMATION_SCALE = True      # P2: deploy full 1.0x slot on wide-bar confirmations (fixed 1L)  # Also unlock HTF when trades_today > 0 and net <= 0
HTF_SL_PCT = 1.75
HTF_TRAIL_ACTIVATE_PCT = 5.0
HTF_TRAIL_DROP_PCT = 2.5
HTF_PROG_TRAIL_ACTIVATE_PCT = 8.0
HTF_PROG_TRAIL_DROP_PCT = 2.0
HTF_MAX_TRADES_PER_DAY = 1
ENABLE_SHORT_ORL = False
SHORT_ORL_START = dtime(9, 45)
SHORT_ORL_CUTOFF = dtime(13, 30)
SHORT_MIN_MARKET_BREADTH_PCT = 0.08
SHORT_MAX_MARKET_BREADTH_PCT = 0.32
MAX_SHORT_TRADES_PER_DAY = 2
SHORT_MIN_SCORE = 150.0
ENABLE_TOP_GAINER = True
ENABLE_STANDALONE_TOP_SLEEVE = False
TOP_GAINER_START = dtime(9, 35)
TOP_GAINER_MIN_BREADTH_PCT = 0.20
TOP_GAINER_CUTOFF = dtime(11, 0)
TOP_GAINER_MAX_RANK = 3
TOP_GAINER_MIN_TURNOVER_INR = 20000000.0
TOP_GAINER_MIN_INTRA_GAIN_PCT = 2.5
ENABLE_TOP_LOSER = False
TOP_LOSER_START = dtime(9, 45)
TOP_LOSER_CUTOFF = dtime(13, 30)
TOP_LOSER_MAX_RANK = 5
TOP_LOSER_MAX_BREADTH_PCT = 0.40
TOP_LOSER_MIN_TURNOVER_INR = 20000000.0
TOP_LOSER_MIN_INTRA_DROP_PCT = 2.5
ENABLE_VREV_THRUST = False
VREV_START = dtime(11, 0)
VREV_CUTOFF = dtime(14, 15)
VREV_MAX_MIN_BREADTH_PCT = 0.42
VREV_MIN_BREADTH_THRUST_PCT = 0.10
RECOV_UNLOCK_MAX_REALIZED_INR = 500.0
MIN_OPENING_GAP_PCT = -99.0
OR_END_TIME = dtime(9, 30)
ENTRY_START = dtime(9, 45)
ENTRY_CUTOFF = dtime(12, 30)
MIN_DAY_GAIN_PCT = 2.5
MIN_INTRADAY_GAIN_PCT = 0.0
MAX_DAY_GAIN_PCT = 5.25
TREND_WINDOW = 10
MIN_15M_CLIMB_PCT = 0.60
MAX_15M_CLIMB_PCT = 2.50
MIN_SMOOTHNESS = 0.35
MIN_15M_AVG_RVOL = 1.35
MAX_15M_AVG_RVOL = 99.0
MIN_15M_TURNOVER_INR = 5000000.0  # ₹50 Lakhs cumulative turnover over 10m (₹5L/min institutional flow)
MAX_DIST_FROM_HIGH_PCT = 0.40
MAX_VWAP_EXT_PCT = 99.0
MAX_ENTRY_PRICE = 15000.0
MIN_SCORE = 165.0
STOP_LOSS_PCT = 1.5
BREAKEVEN_ACTIVATE_PCT = 0.0  # BE OFF (paired with <=₹50Cr cap: +₹10,166 / -42% DD plateau)
TRAIL_ACTIVATE_PCT = 4.0
TRAIL_DROP_PCT = 2.0
PROGRESSIVE_TRAIL_ACTIVATE_PCT = 6.0
PROGRESSIVE_TRAIL_DROP_PCT = 1.2
TIME_STOP_MINUTES = 0
TIME_STOP_MIN_PEAK_PCT = 0.5
# Combo 7C: Jesse ATR14 Stops/Trail + Freqtrade Time-Decay ROI + 5-Min HTF Filter
ATR_PERIOD = 14
ATR_SL_MULT = 1.2
ATR_SL_MIN_PCT = 0.75
ATR_SL_MAX_PCT = 1.5
ATR_TRAIL_MULT = 1.2
ATR_TRAIL_MIN_PCT = 1.5
ATR_TRAIL_MAX_PCT = 2.0
DECAY_ROI_1_BARS = 60
DECAY_ROI_1_FADE_BARS = 30          # D1b: tighten decay lock to 30m when dBrd15 < -2%
DECAY_ROI_1_FADE_SLOPE = -0.02
DECAY_ROI_1_PEAK_PCT = 2.0
DECAY_ROI_1_LOCK_PCT = 1.2
DECAY_ROI_1_PEAK_FRAC = 0.75    # Peak-scaled 60m lock: max(1.2%, 55% of peak gain) when peak >= +2.5%
VOL_TOP5_BYPASS_MIN_BREADTH = 0.25  # Allow Top-3 (TOP_GAINER_MAX_RANK) NSE Gainer [VOL] breakouts when breadth >= 25%
ENABLE_P8_CATALYST = True
ENABLE_STAIR_SLEEVE = False
from exhaustion_filter import build_prior_exhaustion_map
ENABLE_BREADTH_SECTOR_SIZING = False
ENABLE_EXHAUSTION_FILTER = True
MAX_PRIOR_DAY_OC_PCT = 4.0
MAX_PRIOR_2SESS_CC_PCT = 6.0
MAX_MOM_TURNOVER_CR = 50.0          # Cap TOP/VOL cumulative turnover (INR Cr) through confirm bar
ENFORCE_MOM_TURNOVER_CAP = True     # True = enforce <= MAX_MOM_TURNOVER_CR (₹50Cr cap + BE OFF plateau)
exhaustion_map: dict = {}
_exh_logged: set = set()
_turn_shadow_logged: set = set()
BREADTH_SLOPE15_HALF_THRESHOLD = -0.02
BREADTH_SECTOR_SLOT_MULT = 0.5
DECAY_ROI_2_BARS = 0
DECAY_ROI_2_PEAK_PCT = 1.2
DECAY_ROI_2_LOCK_PCT = 0.5
USE_HTF5_FILTER = True
HTF5_EMA_PERIOD = 8
# Round 2 Winners: 1-Bar Hold Confirmation + 10m DOA Stall Exit + Tier-1 BE Lock
CONFIRM_1BAR = True
DOA_STALL_MINUTES = 0
DOA_STALL_MIN_PEAK_PCT = 0.25
TIER1_BE_ACTIVATE_PCT = 0.0
TIER1_BE_LOCK_PCT = 0.15
# Legacy constants kept for detector compatibility
MIN_RVOL = 1.4
MIN_TURNOVER_INR = 1000000.0
MIN_PREOPEN_GAP_PCT = 3.0
MAX_PREOPEN_GAP_PCT = 15.0
MIN_PREOPEN_TURNOVER_INR = 2500000.0


RECORD_ONLY = sys.argv[1:] == ["--record-only"]
LIVE_CLI = sys.argv[1:] == ["--live"]
PAPER_SESSION = not RECORD_ONLY and not LIVE_CLI
trader = None

if PAPER_SESSION:
    LIVE_MODE = False
    ENABLE_P8_CATALYST = True
    ENABLE_STAIR_SLEEVE = False


def make_tracker(paper_type=PaperTrader, **journal):
    if not journal:
        journal = {"state_file": DEFAULT_STATE_FILE}
    if LIVE_MODE and not PAPER_SESSION:
        from broker_executor import HDFCBrokerExecutor
        return HDFCBrokerExecutor(
            is_live=True,
            base_capital=BASE_CAPITAL,
            max_slots=MAX_SLOTS,
            slot_amount=BASE_CAPITAL * DEPLOYABLE_CAPITAL_PCT,
            max_trades_per_day=MAX_TRADES_PER_DAY,
            max_sl_per_day=MAX_SL_PER_DAY,
            max_daily_loss_inr=MAX_DAILY_LOSS_INR,
            daily_loss_pct=DAILY_LOSS_PCT,
            compound_equity=COMPOUND_EQUITY,
            deployable_pct=DEPLOYABLE_CAPITAL_PCT,
            unthrottled_slot=UNTHROTTLED_SLOT,
            recycle_intraday_profit=RECYCLE_INTRADAY_PROFIT,
            daily_profit_lock_inr=DAILY_PROFIT_LOCK_INR,
            per_trade_tp_pct=PER_TRADE_TP_PCT,
            stop_loss_pct=STOP_LOSS_PCT,
            breakeven_activate_pct=BREAKEVEN_ACTIVATE_PCT,
            trail_activate_pct=TRAIL_ACTIVATE_PCT,
            trail_drop_pct=TRAIL_DROP_PCT,
            progressive_trail_activate_pct=PROGRESSIVE_TRAIL_ACTIVATE_PCT,
            progressive_trail_drop_pct=PROGRESSIVE_TRAIL_DROP_PCT,
            time_stop_minutes=TIME_STOP_MINUTES,
            time_stop_min_peak_pct=TIME_STOP_MIN_PEAK_PCT,
            atr_sl_mult=ATR_SL_MULT,
            atr_sl_min_pct=ATR_SL_MIN_PCT,
            atr_sl_max_pct=ATR_SL_MAX_PCT,
            atr_trail_mult=ATR_TRAIL_MULT,
            atr_trail_min_pct=ATR_TRAIL_MIN_PCT,
            atr_trail_max_pct=ATR_TRAIL_MAX_PCT,
            decay_roi_1_bars=DECAY_ROI_1_BARS,
            decay_roi_1_fade_bars=DECAY_ROI_1_FADE_BARS,
            decay_roi_1_fade_slope=DECAY_ROI_1_FADE_SLOPE,
            decay_roi_1_peak_pct=DECAY_ROI_1_PEAK_PCT,
            decay_roi_1_lock_pct=DECAY_ROI_1_LOCK_PCT,
            decay_roi_2_bars=DECAY_ROI_2_BARS,
            decay_roi_2_peak_pct=DECAY_ROI_2_PEAK_PCT,
            decay_roi_2_lock_pct=DECAY_ROI_2_LOCK_PCT,
            doa_stall_minutes=DOA_STALL_MINUTES,
            doa_stall_min_peak_pct=DOA_STALL_MIN_PEAK_PCT,
            tier1_be_activate_pct=TIER1_BE_ACTIVATE_PCT,
            tier1_be_lock_pct=TIER1_BE_LOCK_PCT,
            decay_roi_1_peak_frac=DECAY_ROI_1_PEAK_FRAC,
            giveback_guard_pct=GIVEBACK_GUARD_PCT,
            weak_breadth_exc_enabled=WEAK_BREADTH_EXC_ENABLED,
            weak_breadth_exc_min_cushion_pct=WEAK_BREADTH_EXC_MIN_CUSHION_PCT,
            weak_breadth_exc_min_breadth=WEAK_BREADTH_EXC_MIN_BREADTH,
            weak_breadth_exc_slot_mult=WEAK_BREADTH_EXC_SLOT_MULT,
        )
    eff_cost_model = journal.get("cost_model") or PAPER_COSTS
    _journal = {k: v for k, v in journal.items() if k != "cost_model"}
    return paper_type(
        initial_capital=BASE_CAPITAL,
        risk_per_trade_pct=1.0,
        trail_pct=TRAIL_DROP_PCT,
        max_open_positions=MAX_SLOTS,
        max_alloc_pct=100.0,
        slot_amount=BASE_CAPITAL * DEPLOYABLE_CAPITAL_PCT,
        max_trades_per_day=MAX_TRADES_PER_DAY,
        max_sl_per_day=MAX_SL_PER_DAY,
        max_daily_loss_inr=MAX_DAILY_LOSS_INR,
        daily_loss_pct=DAILY_LOSS_PCT,
        compound_equity=COMPOUND_EQUITY,
        deployable_pct=DEPLOYABLE_CAPITAL_PCT,
        unthrottled_slot=UNTHROTTLED_SLOT,
        recycle_intraday_profit=RECYCLE_INTRADAY_PROFIT,
        daily_profit_lock_inr=DAILY_PROFIT_LOCK_INR,
        per_trade_tp_pct=PER_TRADE_TP_PCT,
        stop_loss_pct=STOP_LOSS_PCT,
        breakeven_activate_pct=BREAKEVEN_ACTIVATE_PCT,
        trail_activate_pct=TRAIL_ACTIVATE_PCT,
        trail_drop_pct=TRAIL_DROP_PCT,
        progressive_trail_activate_pct=PROGRESSIVE_TRAIL_ACTIVATE_PCT,
        progressive_trail_drop_pct=PROGRESSIVE_TRAIL_DROP_PCT,
        time_stop_minutes=TIME_STOP_MINUTES,
        time_stop_min_peak_pct=TIME_STOP_MIN_PEAK_PCT,
        atr_sl_mult=ATR_SL_MULT,
        atr_sl_min_pct=ATR_SL_MIN_PCT,
        atr_sl_max_pct=ATR_SL_MAX_PCT,
        atr_trail_mult=ATR_TRAIL_MULT,
        atr_trail_min_pct=ATR_TRAIL_MIN_PCT,
        atr_trail_max_pct=ATR_TRAIL_MAX_PCT,
        decay_roi_1_bars=DECAY_ROI_1_BARS,
        decay_roi_1_fade_bars=DECAY_ROI_1_FADE_BARS,
        decay_roi_1_fade_slope=DECAY_ROI_1_FADE_SLOPE,
        decay_roi_1_peak_pct=DECAY_ROI_1_PEAK_PCT,
        decay_roi_1_lock_pct=DECAY_ROI_1_LOCK_PCT,
        decay_roi_2_bars=DECAY_ROI_2_BARS,
        decay_roi_2_peak_pct=DECAY_ROI_2_PEAK_PCT,
        decay_roi_2_lock_pct=DECAY_ROI_2_LOCK_PCT,
        doa_stall_minutes=DOA_STALL_MINUTES,
        doa_stall_min_peak_pct=DOA_STALL_MIN_PEAK_PCT,
        tier1_be_activate_pct=TIER1_BE_ACTIVATE_PCT,
        tier1_be_lock_pct=TIER1_BE_LOCK_PCT,
        decay_roi_1_peak_frac=DECAY_ROI_1_PEAK_FRAC,
        giveback_guard_pct=GIVEBACK_GUARD_PCT,
        weak_breadth_exc_enabled=WEAK_BREADTH_EXC_ENABLED,
        weak_breadth_exc_min_cushion_pct=WEAK_BREADTH_EXC_MIN_CUSHION_PCT,
        weak_breadth_exc_min_breadth=WEAK_BREADTH_EXC_MIN_BREADTH,
        weak_breadth_exc_slot_mult=WEAK_BREADTH_EXC_SLOT_MULT,
        cost_model=eff_cost_model,
        **_journal,
    )

class SessionTrader(PaperTrader):
    def _entry_budget(self, alert, slot):
        budget = first_top_budget(slot, alert.direction, self.trades_today) * (1.0 if (FULL_CONFIRMATION_SCALE and alert.confirmation_scale > 0) else alert.confirmation_scale)
        if getattr(alert, "breadth_sector_half", False):
            budget = min(budget, self.slot_amount * BREADTH_SECTOR_SLOT_MULT)
        return budget

    def evaluate_entry(self, alert, fill_price=None, fill_time=None, is_exc=False):
        if FULL_CONFIRMATION_SCALE and getattr(alert, 'confirmation_scale', 0.0) > 0:
            alert.confirmation_scale = 1.0
        if (getattr(alert, "is_short_orl", False) or getattr(alert, "is_top_loser", False)
                or alert.direction not in {"OPENING GAP SURGE", "GRADUAL CLIMBER",
                                            "TOP GAINER SURGE", "PM WASHOUT RECLAIM", "HIGH TIGHT FLAG"}):
            return None
        if not fill_price or not (0 < fill_price <= MAX_ENTRY_PRICE):
            return None
        if ENABLE_EXHAUSTION_FILTER:
            _exh_info = exhaustion_map.get(alert.symbol)
            if _exh_info and _exh_info[2]:
                if alert.symbol not in _exh_logged:
                    _exh_logged.add(alert.symbol)
                    print(f"[EXH-SKIP] {alert.symbol} {alert.direction} | {_exh_info[2]}", flush=True)
                return None
        result = super().evaluate_entry(alert, fill_price, fill_time, is_exc)
        if result:
            size_note = " | full-size first TOP" if self.trades_today == 1 and alert.direction == "TOP GAINER SURGE" else ""
            if alert.confirmation_scale < 1:
                size_note += " | wide confirmation, budget halved"
            if getattr(alert, "breadth_sector_half", False):
                size_note += f" | A3 50% cap (dBrd15 {getattr(alert, 'breadth_slope15', 0.0):+.1%})"
            print(f"[PAPER] {alert.symbol} {alert.direction} at {fill_time}{size_note}", flush=True)
        return result

    def update_price(self, symbol, current_price, timestamp, is_bar_close=True):
        pos = self.open_positions.get(symbol)
        if not pos or current_price <= 0:
            return
        prior_peak = pos.highest_price
        super().update_price(symbol, current_price, timestamp, is_bar_close)
        if symbol not in self.open_positions or pos.is_short or pos.is_early_gap or pos.is_pm_wash or getattr(pos, "is_htf", False):
            return
        # Persist the first qualifying tick even if a restart precedes the bar close.
        if (prior_peak < pos.entry_price * (1 + STALL_PEAK_FRACTION) <= pos.highest_price
                or prior_peak < pos.entry_price * 1.02 <= pos.highest_price):
            self._save_state()
        if pos.highest_price < pos.entry_price * (1 + STALL_PEAK_FRACTION):
            return
        # Entry-minute boundaries match the replay even on a delayed first quote.
        start = datetime.fromisoformat(pos.entry_time[:16])
        elapsed = datetime.fromisoformat(timestamp[:16]) - start
        floor = stalled_breakout_floor(pos.entry_price, pos.highest_price, int(elapsed.total_seconds() // 60))
        if floor and current_price <= floor:
            self._exit_position(symbol, current_price, timestamp, "STALL_60M")

    def _load_state(self):
        if not self.state_file or not self.state_file.exists():
            return
        data = json.loads(self.state_file.read_text(encoding="utf-8"))
        if data["current_day"] != self.current_day:
            raise RuntimeError("Paper state is from another date. Refusing to overwrite it.")
        super()._load_state()
        if (set(self.open_positions) != set(data["positions"])
                or self.trades_today != data["day_trades"].get(self.current_day,0)
                or self.capital != data["capital"]):
            raise RuntimeError("Paper state could not be restored safely.")


def record_rising_entry(directory, alert, position):
    ranks = alert.rising
    directory.mkdir(parents=True, exist_ok=True)
    entry_time = position["entry_time"] if isinstance(position, dict) else position.entry_time
    entry_price = position["entry_price"] if isinstance(position, dict) else position.entry_price
    qty = position["quantity"] if isinstance(position, dict) else position.initial_quantity
    path = directory / "rising_entries.csv"
    with path.open("a", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        if file.tell() == 0:
            writer.writerow(["symbol", "trigger_ist", "confirmation_ist", "fill_ist", "rank_5m_before",
                             "trigger_rank", "confirmation_rank", "green_fraction", "entry_price", "quantity"])
        writer.writerow([alert.symbol, alert.trigger_stamp, alert.timestamp, entry_time,
                         *ranks, entry_price, qty])
    print(f"[RISING] {alert.symbol} ranks {ranks.previous} -> {ranks.trigger} -> {ranks.confirmation}"
          f" | breadth {ranks.breadth:.1%}", flush=True)


def save_gainer_review(directory, symbols, references, prices, last_seen, traded, session):
    """Review all subscriptions after the close without using closing ranks for entries."""
    rows = []
    for symbol in symbols:
        ref, price = references.get(symbol, 0), prices.get(symbol, 0)
        seen = last_seen.get(symbol)
        fresh = seen and seen.strftime("%Y-%m-%d %H:%M") == session + " 15:29"
        gain = 100 * (price / ref - 1) if ref > 0 and price > 0 and fresh else None
        rows.append((symbol, gain, seen, ref, price))
    rows.sort(key=lambda row: (row[1] is None, -(row[1] or 0), row[0]))
    path = directory / "gainers.csv"
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["rank", "symbol", "gain_pct", "traded", "previous_close", "last_price", "last_quote_ist"])
        for i, (symbol, gain, seen, ref, price) in enumerate(rows, 1):
            writer.writerow([i if gain is not None and gain > 0 else "", symbol,
                             round(gain, 3) if gain is not None else "", int(symbol in traded),
                             ref or "", price or "", seen.isoformat() if seen else ""])
    print(f"[PAPER] End-of-day watchlist saved to {path}", flush=True)


def make_trader(directory):
    directory.mkdir(exist_ok=True,parents=True)
    journal = directory / "trades.csv"
    if journal.exists():
        with journal.open(encoding="utf-8",newline="") as f:
            reader=csv.reader(f)
            if next(reader,None)!=CSV_HEADER:
                raise RuntimeError("Unrecognized paper journal. Refusing to replace it.")
            if next(reader,None) and not (directory/"state.json").exists():
                raise RuntimeError("Existing trades have no matching state file.")
    if LIVE_MODE:
        raise RuntimeError("Paper sessions cannot initialize a broker.")
    return make_tracker(SessionTrader, log_file=journal, state_file=directory / "state.json",
                        cost_model=PAPER_COSTS)


TOKEN_MAP_FILE = BASE_DIR / "token_map.json"
WS_BASE = "wss://developer.hdfcsec.com/wsapi/v1/session"

WS_CONNECT_START = dtime(9, 6)
WS_ZOMBIE_SILENCE_SEC = 30.0
PREOPEN_START = dtime(9, 8)
MARKET_OPEN = dtime(9, 15)
OPEN_MINUTE_END = dtime(9, 16)
MARKET_CLOSE = dtime(15, 30)

MAX_PER_SOCKET = 250

OPEN_MINUTE = MARKET_OPEN.hour * 60 + MARKET_OPEN.minute
LATE_WINDOWS = {
    "TOP GAINER SURGE": 6,
    "GRADUAL CLIMBER": TREND_WINDOW + 1,
    "PM WASHOUT RECLAIM": 15,
    "HIGH TIGHT FLAG": HTF_MIN_BASE_BARS + 1,
}


def minute_number(t):
    return t.hour * 60 + t.minute


def has_entry_history(minutes, end, direction, *, late, confirmed=False):
    """Require a continuous trigger window plus its confirmation bar ending at `end`."""
    if direction == "OPENING GAP SURGE":
        return end == OPEN_MINUTE and OPEN_MINUTE in minutes
    if not OPEN_MINUTE <= end < minute_number(MARKET_CLOSE) or direction not in LATE_WINDOWS:
        return False
    required = LATE_WINDOWS[direction] + int(confirmed)
    start = end - required + 1
    return start >= OPEN_MINUTE and all(m in minutes for m in range(start, end + 1))



def load_token_map():
    if not TOKEN_MAP_FILE.exists():
        raise FileNotFoundError("token_map.json not found. Run token_resolver.py first.")
    with open(TOKEN_MAP_FILE, "r", encoding="utf-8") as f:
        sym_to_tok = json.load(f)
    tok_to_sym = {str(tok): sym for sym, tok in sym_to_tok.items()}
    if len(tok_to_sym) != len(sym_to_tok) or any(not t.isdecimal() or int(t) <= 0 for t in tok_to_sym):
        raise SystemExit("Invalid or duplicate exchange tokens. Check token_resolver.py.")
    universe = BASE_DIR / "nifty_total_market_750.csv"
    if universe.exists():
        with universe.open(encoding="utf-8-sig", newline="") as file:
            names = {row["Symbol"].strip().upper() for row in csv.DictReader(file) if row.get("Symbol")}
        missing = sorted(names - sym_to_tok.keys())
        print(f"[*] Watchlist mapped {len(names)-len(missing)}/{len(names)} | unresolved: {', '.join(missing) or 'none'}")
    return sym_to_tok, tok_to_sym


def display_alert(alert: SpikeAlert):
    print("\n" + "=" * 72)
    print(f"[+] [{alert.direction}] >> {alert.symbol}")
    print("=" * 72)
    print(f" Time         : {alert.timestamp}")
    print(f" Price        : ₹{alert.current_price:.2f} (Day Gain: {alert.price_change_pct:+.2f}%)")
    print(f" Bar Volume   : {alert.current_volume:,} shares")
    print(f" Baseline Avg : {int(alert.avg_volume):,} shares")
    print(f" RVOL         : {alert.rvol:.2f}x average volume (Smoothness: {alert.buy_ratio:.0%})")
    print("=" * 72 + "\n")


def _http_status(exc: Exception):
    status = getattr(exc, "status_code", None)
    if status is None:
        status = getattr(getattr(exc, "response", None), "status_code", None)
    return status


# --- PURE-PYTHON HDFC BINARY PROTOBUF TICK DECODER ---
def _read_varint(buf: bytes, pos: int):
    res, shift, n = 0, 0, len(buf)
    while pos < n:
        b = buf[pos]
        pos += 1
        res |= (b & 0x7F) << shift
        if not (b & 0x80):
            return res, pos
        shift += 7
    return res, pos


def _parse_proto_fields(buf: bytes) -> list[tuple[int, object]]:
    pos, n, out = 0, len(buf), []
    while pos < n:
        tag, pos = _read_varint(buf, pos)
        field_num, wire_type = tag >> 3, tag & 0x07
        if wire_type == 0:
            val, pos = _read_varint(buf, pos)
            out.append((field_num, val))
        elif wire_type == 1:
            if pos + 8 > n:
                break
            out.append((field_num, struct.unpack("<d", buf[pos:pos + 8])[0]))
            pos += 8
        elif wire_type == 2:
            length, pos = _read_varint(buf, pos)
            if pos + length > n:
                break
            out.append((field_num, buf[pos:pos + length]))
            pos += length
        elif wire_type == 5:
            if pos + 4 > n:
                break
            out.append((field_num, struct.unpack("<f", buf[pos:pos + 4])[0]))
            pos += 4
        else:
            break
    return out


_MBP_SCHEMA_SAMPLES: list[dict] = []
_MBP_SCHEMA_SAVED = False


def _dump_mbp_sample(token_id, quote_bytes: bytes):
    global _MBP_SCHEMA_SAVED
    if _MBP_SCHEMA_SAVED:
        return
    try:
        from pathlib import Path
        fields_info = []
        for fn, fv in _parse_proto_fields(quote_bytes):
            if isinstance(fv, bytes):
                sub = [(sf, type(sv).__name__, (sv if not isinstance(sv, bytes) else f"bytes({len(sv)})")) for sf, sv in _parse_proto_fields(fv)]
                fields_info.append({"tag": fn, "type": "bytes", "len": len(fv), "sub": sub[:12]})
            else:
                fields_info.append({"tag": fn, "type": type(fv).__name__, "val": fv})
        if len(fields_info) >= 4:
            _MBP_SCHEMA_SAMPLES.append({"token_id": str(token_id), "fields": fields_info})
        if len(_MBP_SCHEMA_SAMPLES) >= 3:
            log_dir = BASE_DIR / "logs"
            log_dir.mkdir(exist_ok=True)
            (log_dir / "hdfc_mbp_schema_sample.json").write_text(json.dumps(_MBP_SCHEMA_SAMPLES, indent=2), encoding="utf-8")
            _MBP_SCHEMA_SAVED = True
    except Exception:
        _MBP_SCHEMA_SAVED = True


def decode_hdfc_binary_ticks(raw: bytes) -> list[tuple[str, float, int]]:
    ticks = []
    for f_num, f_val in _parse_proto_fields(raw):
        if f_num != 1 or not isinstance(f_val, bytes):
            continue
        env = dict(_parse_proto_fields(f_val))
        token_id, quote_bytes = env.get(1), env.get(2)
        if token_id is None or not isinstance(quote_bytes, bytes):
            continue
        if not _MBP_SCHEMA_SAVED:
            _dump_mbp_sample(token_id, quote_bytes)
        quote = dict(_parse_proto_fields(quote_bytes))
        ltp = quote.get(1)
        if isinstance(token_id, bytes):
            token_id = token_id.decode("ascii", errors="ignore").removeprefix("NSE_")
        cum_vol = quote.get(9, 0)
        if isinstance(ltp, (int, float)) and ltp > 0:
            ticks.append((str(token_id), float(ltp), int(cum_vol or 0)))
    return ticks


def _parse_bar_time(ts_str: str):
    try:
        t_part = str(ts_str).strip().split(" ")[1]
        hh, mm, ss = map(int, t_part.split(":")[:3])
        return dtime(hh, mm, ss)
    except Exception:
        return None


async def stream_and_track():
    if (RECORD_ONLY or PAPER_SESSION) and now_ist().time() >= MARKET_CLOSE:
        raise SystemExit("Regular session ended. Start before 09:15 IST for the next session.")
    token = get_access_token()
    if not token:
        raise SystemExit("No valid session token found. Run auth.py first.")

    sym_to_tok, tok_to_sym = load_token_map()
    if not sym_to_tok:
        raise SystemExit("No symbols in token_map.json")
    detector = VolumeSpikeDetector(
        window=20, rvol_threshold=MIN_RVOL, min_turnover_inr=MIN_TURNOVER_INR,
        max_base_range_pct=2.0, cooldown_bars=45,
    )
    builder = CandleBuilder()
    last_ltp: dict = {}
    prev_close_map: dict = {}
    preopen_ltp: dict = {}
    preopen_vol: dict = {}
    open_price_map: dict = {}
    or_high_map: dict = {}
    or_low_map: dict = {}
    day_high_map: dict = {}
    day_low_map: dict = {}
    vol_windows: dict = {}
    open_windows: dict = {}
    close_windows: dict = {}
    rvol_windows: dict = {}
    turn_windows: dict = {}
    vwap_pv_map: dict = {}
    vwap_vol_map: dict = {}
    cum_turnover_map: dict = {}
    ema5_map: dict = {}
    ema15_map: dict = {}
    tr_windows: dict = {}
    prev_bar_close_map: dict = {}
    atr_pct_map: dict = {}
    htf5_state: dict = {}
    pending_confirmations: dict = {}
    wash_live_state: dict = {}
    htf_live_state: dict = {}
    htf_lb_snaps: dict = {}
    short_orl_fired: set = set()
    top_gainer_fired: set = set()
    top_loser_fired: set = set()
    vrev_fired: set = set()
    breadth_state = {"min_today": 1.0}
    breadth_history: dict[int, float] = {}
    triggered_today: set = set(getattr(trader, "traded_syms_today", set()))
    pending_alerts: list = []
    pending_stair_cands: list = []
    catalyst_engine = CatalystEngine(set(sym_to_tok.keys())) if not RECORD_ONLY and (ENABLE_P8_CATALYST or ENABLE_STAIR_SLEEVE or ENABLE_BREADTH_SECTOR_SIZING) else None
    stair_tracker = StairTracker() if ENABLE_STAIR_SLEEVE else None
    if catalyst_engine is not None:
        if ENABLE_P8_CATALYST or ENABLE_STAIR_SLEEVE:
            catalyst_engine.start_live_polling(poll_interval_sec=60)
        else:
            catalyst_engine.load_sector_map(refresh_if_stale_days=None)
    state = {"preopen_previewed": False, "preopen_executed": False}
    stats = {"ticks": 0, "quotes": 0, "errors": 0}
    shutdown = asyncio.Event()

    today_str = now_ist().strftime("%Y-%m-%d")
    symbols_list = list(sym_to_tok.keys())
    try:
        historical_data = {} if RECORD_ONLY else preload_intraday_history(symbols_list, previous_closes=prev_close_map)
    except Exception as exc:
        raise SystemExit(f"InvestRight warm-up failed ({type(exc).__name__}). Check auth.py and network.") from None
    if PAPER_SESSION and not prev_close_map:
        print("[!] No HDFC reference prices. Recording will continue. Entries require a previous close.")
    exhaustion_map.clear()
    _exh_logged.clear()
    _turn_shadow_logged.clear()
    if not RECORD_ONLY and ENABLE_EXHAUSTION_FILTER:
        _exh_map, _exh_meta = build_prior_exhaustion_map(
            historical_data, today_str,
            max_oc_pct=MAX_PRIOR_DAY_OC_PCT,
            max_2sess_cc_pct=MAX_PRIOR_2SESS_CC_PCT,
        )
        if len(_exh_meta["prior_dates"]) < 3 or len(_exh_map) < 600:
            print(
                f"[*] Preload had {len(_exh_meta['prior_dates'])} prior day(s) / {len(_exh_map)} syms "
                f"({_exh_meta['prior_dates']}); loading exhaustion stats from hdfc_history_cache.pkl...",
                flush=True,
            )
            _cache_file = BASE_DIR / "hdfc_history_cache.pkl"
            if _cache_file.exists():
                import gc as _gc
                import pickle as _pkl
                with _cache_file.open("rb") as _cf:
                    _raw_exh_cache = _pkl.load(_cf)
                _exh_map, _exh_meta = build_prior_exhaustion_map(
                    _raw_exh_cache, today_str,
                    max_oc_pct=MAX_PRIOR_DAY_OC_PCT,
                    max_2sess_cc_pct=MAX_PRIOR_2SESS_CC_PCT,
                )
                del _raw_exh_cache
                _gc.collect()
        exhaustion_map.update(_exh_map)
        print(
            f"[*] Exhaustion filter ON (OC>={MAX_PRIOR_DAY_OC_PCT:.1f}% or 2sCC>={MAX_PRIOR_2SESS_CC_PCT:.1f}%): "
            f"{_exh_meta['blocked']}/{len(exhaustion_map)} blocked | prior_dates={_exh_meta['prior_dates']} "
            f"| missing_p1={_exh_meta.get('missing_p1', 0)} | ignored_mock={len(_exh_meta.get('ignored_mock_dates', []))}",
            flush=True,
        )
        if len(exhaustion_map) < 600:
            print(f"[!] WARNING: Exhaustion map only covers {len(exhaustion_map)} symbols!", flush=True)
        if _exh_meta["prior_dates"]:
            from datetime import date as _date
            _exh_gap_days = (_date.fromisoformat(str(today_str)[:10]) - _date.fromisoformat(_exh_meta["prior_dates"][-1])).days
            if _exh_gap_days > 5:
                print(f"[!] WARNING: Exhaustion p1 ({_exh_meta['prior_dates'][-1]}) is {_exh_gap_days} days old — pull cache before live!", flush=True)
        else:
            print("[!] WARNING: Exhaustion map has 0 prior trading dates — filter will fail open!", flush=True)
    last_seen = {}
    seen_minutes = {}
    # Use the first market quote, since even an on-time launch can connect late.
    late_session = None
    leaderboard = ClosedLeaderboard(symbols_list, minimum_coverage=0.65) if not RECORD_ONLY else None

    k5 = 2.0 / (5.0 + 1.0)
    k15 = 2.0 / (15.0 + 1.0)

    _warm_btot: dict = {}
    _warm_bgrn: dict = {}
    for sym, bars in historical_data.items():
        prior_bars = [b for b in bars if str(b.get("timestamp", "")) < today_str][-200:]
        today_bars = [b for b in bars if str(b.get("timestamp", "")).startswith(today_str)]

        if prior_bars:
            if not (prev_close_map.get(sym, 0.0) > 0):
                _nse_pc = prior_bars[-1].get("nse_prev_close")
                if not _nse_pc:
                    from backtest_ranked import compute_nse_prev_close as _compute_nse_pc
                    _nse_pc = _compute_nse_pc(prior_bars)
                prev_close_map[sym] = float(_nse_pc or prior_bars[-1]["close"])
            detector.seed_history(sym, prior_bars)
            vol_windows[sym] = deque((int(b.get("volume", 0)) for b in prior_bars[-20:]), maxlen=20)
        else:
            vol_windows[sym] = deque(maxlen=20)
        tr_windows[sym] = deque(maxlen=ATR_PERIOD)
        if prior_bars:
            for pb_i in range(max(1, len(prior_bars) - ATR_PERIOD), len(prior_bars)):
                ph, pl, ppc = float(prior_bars[pb_i]["high"]), float(prior_bars[pb_i]["low"]), float(prior_bars[pb_i - 1]["close"])
                tr_windows[sym].append(max(ph - pl, abs(ph - ppc), abs(pl - ppc)))
            prev_bar_close_map[sym] = float(prior_bars[-1]["close"])
            if tr_windows[sym] and prev_bar_close_map[sym] > 0:
                atr_pct_map[sym] = (sum(tr_windows[sym]) / len(tr_windows[sym])) / prev_bar_close_map[sym] * 100.0
        htf5_state[sym] = {"bucket": None, "open": 0.0, "close": 0.0, "ema": None, "bull": True, "bear": False}

        open_windows[sym] = deque(maxlen=TREND_WINDOW + 1)
        close_windows[sym] = deque(maxlen=TREND_WINDOW + 1)
        rvol_windows[sym] = deque(maxlen=TREND_WINDOW)
        turn_windows[sym] = deque(maxlen=TREND_WINDOW)

        for b in today_bars:
            c_val = float(b.get("close", 0.0))
            o_val = float(b.get("open", c_val))
            h_val = float(b.get("high", c_val))
            l_val = float(b.get("low", c_val))
            b_vol = int(b.get("volume", 0))
            b_t = _parse_bar_time(str(b.get("timestamp", "")))
            if c_val <= 0 or o_val <= 0 or b_t is None:
                continue
            seen_minutes.setdefault(sym, set()).add(minute_number(b_t))

            if sym not in open_price_map and o_val > 0:
                open_price_map[sym] = o_val
            if h_val > day_high_map.get(sym, 0.0):
                day_high_map[sym] = h_val
            if l_val > 0 and l_val < day_low_map.get(sym, 1e9):
                day_low_map[sym] = l_val
            if b_t and b_t < OR_END_TIME and h_val > or_high_map.get(sym, 0.0):
                or_high_map[sym] = h_val
            if b_t and b_t < OR_END_TIME and l_val > 0 and l_val < or_low_map.get(sym, 1e9):
                or_low_map[sym] = l_val

            vwap_pv_map[sym] = vwap_pv_map.get(sym, 0.0) + ((h_val + l_val + c_val) / 3.0) * b_vol
            vwap_vol_map[sym] = vwap_vol_map.get(sym, 0) + b_vol
            cum_turnover_map[sym] = cum_turnover_map.get(sym, 0.0) + (c_val * b_vol)
            if leaderboard is not None:
                leaderboard.add(b["timestamp"], sym, c_val, prev_close_map.get(sym, 0), cum_turnover_map[sym])
            ema5_map[sym] = c_val if sym not in ema5_map else (c_val * k5 + ema5_map[sym] * (1.0 - k5))
            ema15_map[sym] = c_val if sym not in ema15_map else (c_val * k15 + ema15_map[sym] * (1.0 - k15))
            ppc = prev_bar_close_map.get(sym, c_val)
            tr_windows[sym].append(max(h_val - l_val, abs(h_val - ppc), abs(l_val - ppc)))
            prev_bar_close_map[sym] = c_val
            atr_pct_map[sym] = (sum(tr_windows[sym]) / len(tr_windows[sym])) / c_val * 100.0
            if b_t:
                k_htf = 2.0 / (HTF5_EMA_PERIOD + 1.0)
                hs = htf5_state[sym]
                b_min = (b_t.hour * 60 + b_t.minute) // 5
                if hs["bucket"] != b_min:
                    if hs["bucket"] is not None:
                        hs["ema"] = hs["close"] if hs["ema"] is None else (hs["close"] * k_htf + hs["ema"] * (1.0 - k_htf))
                    hs["bucket"] = b_min
                    hs["open"] = o_val
                hs["close"] = c_val
                cur_htf = hs["close"] if hs["ema"] is None else (hs["close"] * k_htf + hs["ema"] * (1.0 - k_htf))
                hs["bull"] = (c_val > cur_htf) and (hs["close"] > hs["open"])
                hs["bear"] = (c_val < cur_htf) and (hs["close"] < hs["open"])
            _b_ts_w = str(b.get("timestamp", ""))
            _pc_w = prev_close_map.get(sym, 0.0)
            if _b_ts_w and _pc_w > 0:
                _warm_btot[_b_ts_w] = _warm_btot.get(_b_ts_w, 0) + 1
                if c_val > _pc_w:
                    _warm_bgrn[_b_ts_w] = _warm_bgrn.get(_b_ts_w, 0) + 1
            _ws_init = wash_live_state.setdefault(sym, {"run_l": 1e9, "lh": deque(maxlen=15), "prev_c": _pc_w or c_val, "prev_vwap": _pc_w or c_val, "fired": False})
            if l_val > 0 and l_val < _ws_init["run_l"]:
                _ws_init["run_l"] = l_val
            if l_val > 0:
                _ws_init["lh"].append(l_val)
            _ws_init["prev_c"] = c_val
            _ws_init["prev_vwap"] = (vwap_pv_map[sym] / vwap_vol_map[sym]) if vwap_vol_map.get(sym, 0) > 0 else c_val
            if ENABLE_HTF_SLEEVE and _pc_w > 0 and b_t is not None:
                _dg_hw = ((c_val - _pc_w) / _pc_w) * 100.0
                if cum_turnover_map[sym] >= HTF_RANK_MIN_TURN_INR and _dg_hw > 0 and _b_ts_w:
                    htf_lb_snaps.setdefault(_b_ts_w, {})[sym] = _dg_hw
                _hs_hw = htf_live_state.setdefault(sym, {"imp_min": None, "imp_hi": 0.0, "dead": False})
                if not _hs_hw["dead"]:
                    _cm_hw = minute_number(b_t)
                    _vw_hw = (vwap_pv_map[sym] / vwap_vol_map[sym]) if vwap_vol_map.get(sym, 0) > 0 else c_val
                    if _hs_hw["imp_min"] is None:
                        if b_t <= HTF_CUTOFF and _dg_hw >= HTF_MIN_IMPULSE_PCT and cum_turnover_map[sym] >= HTF_MIN_IMPULSE_TURN_INR:
                            _hs_hw["imp_min"] = _cm_hw
                            _hs_hw["imp_hi"] = day_high_map.get(sym, h_val)
                    else:
                        _el_hw = _cm_hw - _hs_hw["imp_min"]
                        if b_t > HTF_CUTOFF or _el_hw >= HTF_MAX_BASE_BARS:
                            _hs_hw["dead"] = True
                        elif c_val < _vw_hw * HTF_VWAP_TOL or (_hs_hw["imp_hi"] > 0 and (_hs_hw["imp_hi"] - l_val) / _hs_hw["imp_hi"] * 100.0 > HTF_MAX_PULLBACK_PCT):
                            _hs_hw["dead"] = True
                        elif _el_hw >= HTF_MIN_BASE_BARS and c_val > _hs_hw["imp_hi"] and c_val > o_val:
                            _hs_hw["dead"] = True
                        elif _el_hw < HTF_MIN_BASE_BARS and h_val > _hs_hw["imp_hi"]:
                            _hs_hw["imp_hi"] = h_val
            if stair_tracker is not None and _b_ts_w and _pc_w > 0:
                stair_tracker.update_1m_bar(sym, _b_ts_w, o_val, h_val, l_val, c_val, b_vol, _pc_w)

            prev_avg = (sum(vol_windows[sym]) / len(vol_windows[sym])) if vol_windows[sym] else 0.0
            b_rvol = (b_vol / prev_avg) if prev_avg > 0 else 0.0
            detector.update_bar(sym, b)
            vol_windows[sym].append(b_vol)
            open_windows[sym].append(o_val)
            close_windows[sym].append(c_val)
            rvol_windows[sym].append(b_rvol)
            turn_windows[sym].append(c_val * b_vol)

    for _w_ts in sorted(_warm_btot.keys()):
        _w_t = _parse_bar_time(_w_ts)
        if _w_t and _warm_btot[_w_ts] >= 100:
            _w_br = _warm_bgrn.get(_w_ts, 0) / _warm_btot[_w_ts]
            if _w_t >= MARKET_OPEN:
                breadth_history[minute_number(_w_t)] = _w_br
            if _w_t >= dtime(9, 30) and _w_br < breadth_state["min_today"]:
                breadth_state["min_today"] = _w_br
    if not RECORD_ONLY:
        missing_refs = sorted(set(symbols_list) - {s for s, price in prev_close_map.items() if price > 0})
        if missing_refs:
            print(f"[!] Recording only for {len(missing_refs)} symbols without a reference: {', '.join(missing_refs[:20])}")
        print(f"[*] Engine warmed up ({len(prev_close_map)} stocks with prev_close). Ready for pre-open & live evaluation.")

    ws_url = f"{WS_BASE}?api_key={API_KEY}&token={token}"
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

    all_tokens = list(sym_to_tok.values())
    socket_chunks = [all_tokens[i:i + MAX_PER_SOCKET] for i in range(0, len(all_tokens), MAX_PER_SOCKET)]

    print("\n" + "=" * 72)
    mode_str = "LIVE BROKER" if LIVE_MODE else "PAPER SIMULATOR ONLY | InvestRight data"
    if RECORD_ONLY:
        mode_str = "RECORD ONLY - no orders, no simulated trades"
    print(f"   HDFC WEBSOCKET - {mode_str}")
    print("=" * 72)
    print(f"[*] Total Instruments   : {len(all_tokens)} (split across {len(socket_chunks)} sockets)")
    if not RECORD_ONLY:
        print(f"[*] Slot Budget         : ₹{SLOT_AMOUNT:,.2f} (Max {MAX_SLOTS} concurrent | {MAX_TRADES_PER_DAY}/day)")
    if hasattr(trader, "log_file"):
        print(f"[*] Trades Journal      : {trader.log_file.name}")
    print("=" * 72 + "\n")
    _start_t = now_ist().time()
    if _start_t < WS_CONNECT_START:
        print(
            f"[*] Pre-market standby ({_start_t.strftime('%H:%M:%S')} IST): waiting until "
            f"{WS_CONNECT_START.strftime('%H:%M:%S')} IST before opening WebSockets (prevents early-morning freeze).",
            flush=True,
        )
        if _start_t < dtime(7, 45):
            print(
                "[!] WARNING: InvestRight tokens expire after ~8h. If you ran auth.py before 07:45 IST, "
                "re-run `python auth.py` after 09:00 IST so your token stays valid through 15:30 IST.",
                flush=True,
            )

    sig = inspect.signature(websockets.connect)
    header_param = "additional_headers" if "additional_headers" in sig.parameters else "extra_headers"
    ws_options = {header_param: headers, "ping_interval": 30, "ping_timeout": 40}
    if "open_timeout" in sig.parameters:
        ws_options["open_timeout"] = 20
    if "close_timeout" in sig.parameters:
        ws_options["close_timeout"] = 10

    def scan_preopen_gappers(now_dt, mark_triggered: bool = False) -> list:
        ts_str = now_dt.strftime("%Y-%m-%d %H:%M:%S")
        candidates = []
        for sym, iep in preopen_ltp.items():
            if sym in triggered_today:
                continue
            prev_c = prev_close_map.get(sym, 0.0)
            vol = preopen_vol.get(sym, 0)
            if prev_c <= 0 or iep <= 0 or vol <= 0:
                continue
            gap_pct = ((iep - prev_c) / prev_c) * 100.0
            turnover = iep * vol
            if MIN_PREOPEN_GAP_PCT <= gap_pct <= MAX_PREOPEN_GAP_PCT and turnover >= MIN_PREOPEN_TURNOVER_INR:
                vw = vol_windows.get(sym)
                avg_vol = (sum(vw) / len(vw)) if vw else 0.0
                rvol = (vol / avg_vol) if avg_vol > 0 else 5.0
                score = gap_pct * math.log10(max(turnover, 10.0))
                if mark_triggered:
                    triggered_today.add(sym)
                alert = SpikeAlert(
                    symbol=sym,
                    timestamp=ts_str,
                    current_price=iep,
                    price_change_pct=gap_pct,
                    current_volume=vol,
                    avg_volume=avg_vol,
                    rvol=rvol,
                    buy_ratio=1.0,
                    direction="PRE-OPEN GAP SURGE",
                    is_range_breakout=True,
                )
                candidates.append((score, alert))
        return sorted(candidates, key=lambda x: x[0], reverse=True)

    def collect_alerts(symbol: str, bars: list) -> list:
        """Detects smooth, sustained intraday climbers on every completed 1m bar."""
        append_live_bars(symbol, bars)
        alerts_found = []
        vw = vol_windows.setdefault(symbol, deque(maxlen=20))
        ow = open_windows.setdefault(symbol, deque(maxlen=TREND_WINDOW + 1))
        cw = close_windows.setdefault(symbol, deque(maxlen=TREND_WINDOW + 1))
        rw = rvol_windows.setdefault(symbol, deque(maxlen=TREND_WINDOW))
        tw = turn_windows.setdefault(symbol, deque(maxlen=TREND_WINDOW))
        prev_close = prev_close_map.get(symbol, 0.0)

        for bar in bars:
            close_p = float(bar["close"])
            open_p = float(bar["open"])
            high_p = float(bar.get("high", close_p))
            low_p = float(bar.get("low", close_p))
            vol = int(bar.get("volume", 0))
            turnover = close_p * vol

            if PAPER_SESSION:
                # A completed close can arrive after the next tick. Count the bar,
                # but never execute an exit at an older quote.
                position = trader.open_positions.get(symbol)
                if position and bar["timestamp"][:16] >= position.entry_time[:16]:
                    position.bars_held += 1
                    trader._save_state()

            else:
                if symbol in getattr(trader, "open_positions", {}):
                    _cur_live_px = last_ltp.get(symbol, close_p)
                    trader.update_price(symbol, _cur_live_px, now_ist().strftime("%Y-%m-%d %H:%M:%S"), is_bar_close=True)

            avg_vol = (sum(vw) / len(vw)) if vw else 0.0
            rvol = (vol / avg_vol) if avg_vol > 0 else 0.0
            vw.append(vol)
            detector.update_bar(symbol, bar)

            t_obj = _parse_bar_time(bar.get("timestamp", ""))
            if not t_obj or prev_close <= 0 or close_p <= 0 or open_p <= 0:
                continue
            minute = minute_number(t_obj)
            minutes = seen_minutes.setdefault(symbol, set())
            if late_session and not minutes:
                # The initial partial quote is a volume baseline, not an opening price.
                open_price_map[symbol] = open_p
            minutes.add(minute)
            if stair_tracker is not None:
                _st_cand = stair_tracker.update_1m_bar(symbol, bar["timestamp"], open_p, high_p, low_p, close_p, vol, prev_close)
                if _st_cand is not None:
                    pending_stair_cands.append((now_ist(), _st_cand))

            if CONFIRM_1BAR:
                for _p_key in [k for k in list(pending_confirmations.keys()) if k[0] == symbol]:
                    pend = pending_confirmations.pop(_p_key)
                    is_sh_p = bool(getattr(pend["alert"], "is_short_orl", False))
                    is_tg_p = bool(getattr(pend["alert"], "is_top_gainer", False))
                    is_vr_p = bool(getattr(pend["alert"], "is_vrev", False))
                    is_htf_p = bool(getattr(pend["alert"], "is_htf", False))
                    pend_cutoff = (
                        dtime(12, 3) if is_htf_p else (
                            dtime(14, 17) if is_vr_p else (
                                dtime(14, 27) if getattr(pend["alert"], "is_pm_wash", False) else (
                                    dtime(11, 3) if is_tg_p else (dtime(13, 32) if is_sh_p else dtime(12, 32))
                                )
                            )
                        )
                    )
                    px_ok = ((0 < close_p <= pend["trigger_close"]) if is_sh_p else (close_p >= pend["trigger_close"])) and (not is_htf_p or vol > 0)
                    if t_obj < pend_cutoff and px_ok and close_p <= MAX_ENTRY_PRICE:
                        cand = pend["alert"]
                        if cand.direction in ("TOP GAINER SURGE", "GRADUAL CLIMBER"):
                            cand.confirmation_scale = breakout_scale(
                                cand.timestamp, pend["trigger_close"], pend["atr_pct"], bar
                            )
                            if not cand.confirmation_scale:
                                print(f"[SKIP] {symbol} {bar['timestamp']} failed breakout confirmation")
                                continue
                            cand.confirm_turnover_inr = cum_turnover_map.get(symbol, 0.0) + turnover
                        cand.current_price = close_p
                        cand.timestamp = bar["timestamp"]
                        cand.price_change_pct = ((close_p - prev_close) / prev_close) * 100.0
                        cand.current_volume = vol
                        cand.atr_pct = atr_pct_map.get(symbol, pend["atr_pct"])
                        if is_vr_p:
                            vrev_fired.add(symbol)
                        elif getattr(cand, "is_pm_wash", False):
                            if symbol in wash_live_state:
                                wash_live_state[symbol]["fired"] = True
                            triggered_today.add(symbol)
                        elif cand.direction == "GRADUAL CLIMBER":
                            triggered_today.add(symbol)
                        alerts_found.append((pend["score"], cand))

            if symbol not in open_price_map:
                open_price_map[symbol] = open_p
            if high_p > day_high_map.get(symbol, 0.0):
                day_high_map[symbol] = high_p
            if low_p > 0 and low_p < day_low_map.get(symbol, 1e9):
                day_low_map[symbol] = low_p
            if t_obj < OR_END_TIME and high_p > or_high_map.get(symbol, 0.0):
                or_high_map[symbol] = high_p
            if t_obj < OR_END_TIME and low_p > 0 and low_p < or_low_map.get(symbol, 1e9):
                or_low_map[symbol] = low_p

            vwap_pv_map[symbol] = vwap_pv_map.get(symbol, 0.0) + ((high_p + low_p + close_p) / 3.0) * vol
            vwap_vol_map[symbol] = vwap_vol_map.get(symbol, 0) + vol
            cum_turnover_map[symbol] = cum_turnover_map.get(symbol, 0.0) + turnover
            if leaderboard is not None:
                leaderboard.add(bar["timestamp"], symbol, close_p, prev_close, cum_turnover_map[symbol])
            vwap = (vwap_pv_map[symbol] / vwap_vol_map[symbol]) if vwap_vol_map.get(symbol, 0) > 0 else close_p

            ema5 = close_p if symbol not in ema5_map else (close_p * k5 + ema5_map[symbol] * (1.0 - k5))
            ema15 = close_p if symbol not in ema15_map else (close_p * k15 + ema15_map[symbol] * (1.0 - k15))
            ema5_map[symbol] = ema5
            ema15_map[symbol] = ema15

            tw_tr = tr_windows.setdefault(symbol, deque(maxlen=ATR_PERIOD))
            ppc = prev_bar_close_map.get(symbol, close_p)
            tw_tr.append(max(high_p - low_p, abs(high_p - ppc), abs(low_p - ppc)))
            prev_bar_close_map[symbol] = close_p
            atr_pct_map[symbol] = (sum(tw_tr) / len(tw_tr)) / close_p * 100.0

            k_htf = 2.0 / (HTF5_EMA_PERIOD + 1.0)
            hs = htf5_state.setdefault(symbol, {"bucket": None, "open": 0.0, "close": 0.0, "ema": None, "bull": True, "bear": False})
            b_min = (t_obj.hour * 60 + t_obj.minute) // 5
            if hs["bucket"] != b_min:
                if hs["bucket"] is not None:
                    hs["ema"] = hs["close"] if hs["ema"] is None else (hs["close"] * k_htf + hs["ema"] * (1.0 - k_htf))
                hs["bucket"] = b_min
                hs["open"] = open_p
            hs["close"] = close_p
            cur_htf = hs["close"] if hs["ema"] is None else (hs["close"] * k_htf + hs["ema"] * (1.0 - k_htf))
            hs["bull"] = (close_p > cur_htf) and (hs["close"] > hs["open"])
            hs["bear"] = (close_p < cur_htf) and (hs["close"] < hs["open"])

            ow.append(open_p)
            cw.append(close_p)
            rw.append(rvol)
            tw.append(turnover)

            if ENABLE_GAP_0916 and symbol not in triggered_today and dtime(9, 15) <= t_obj < dtime(9, 16) and len(cw) == 1:
                gap_pct = ((open_p - prev_close) / prev_close) * 100.0
                dg_gap = ((close_p - prev_close) / prev_close) * 100.0
                open_turn = open_p * vol
                if 2.5 <= gap_pct <= 12.0 and dg_gap <= GAP_0916_MAX_DAY_GAIN_PCT and open_turn >= 10000000.0 and close_p >= open_p and close_p <= MAX_ENTRY_PRICE:
                    triggered_today.add(symbol)
                    sc = max(rvol, 2.0) * max(((close_p - prev_close) / prev_close) * 100.0, 0.1)
                    gap_alert = SpikeAlert(
                        symbol=symbol, timestamp=bar["timestamp"], current_price=close_p,
                        price_change_pct=((close_p - prev_close) / prev_close) * 100.0,
                        current_volume=vol, avg_volume=avg_vol, rvol=max(rvol, 2.0),
                        buy_ratio=1.0, direction="OPENING GAP SURGE", is_range_breakout=True,
                    )
                    gap_alert.is_early_gap = True
                    gap_alert.early_sl_pct = 0.75
                    alerts_found.append((sc, gap_alert))
                    continue

            ws_l = wash_live_state.setdefault(symbol, {"run_l": 1e9, "lh": deque(maxlen=15), "prev_c": prev_close, "prev_vwap": prev_close, "fired": False})
            if low_p < ws_l["run_l"]:
                ws_l["run_l"] = low_p
            ws_l["lh"].append(low_p)
            if (
                ENABLE_PM_WASH_REV
                and symbol not in triggered_today
                and not ws_l["fired"]
                and WASH_START <= t_obj <= WASH_CUTOFF
                and len(ws_l["lh"]) == 15
                and has_entry_history(minutes, minute, "PM WASHOUT RECLAIM", late=late_session)
            ):
                min_dg_w = ((ws_l["run_l"] - prev_close) / prev_close) * 100.0
                dg_w = ((close_p - prev_close) / prev_close) * 100.0
                recent_low14 = min(list(ws_l["lh"])[:-1])
                sum_15m_turn_w = sum(tw)
                if (
                    -7.0 <= min_dg_w <= -3.0
                    and -5.5 <= dg_w <= -0.3
                    and recent_low14 > ws_l["run_l"] * 1.002
                    and ws_l["prev_c"] <= ws_l["prev_vwap"]
                    and close_p > vwap
                    and close_p > ema5
                    and close_p > open_p
                    and rvol >= 2.0
                    and sum_15m_turn_w >= 5000000.0
                    and close_p <= MAX_ENTRY_PRICE
                ):
                    sc_w = abs(min_dg_w) * math.log10(max(sum_15m_turn_w / 1e6, 1.5)) * (rvol ** 0.5) * 16.0
                    cand_w = SpikeAlert(
                        symbol=symbol,
                        timestamp=bar["timestamp"],
                        current_price=close_p,
                        price_change_pct=dg_w,
                        current_volume=vol,
                        avg_volume=avg_vol,
                        rvol=rvol,
                        buy_ratio=1.0,
                        direction="PM WASHOUT RECLAIM",
                        is_range_breakout=False,
                    )
                    cand_w.is_pm_wash = True
                    cand_w.atr_pct = atr_pct_map.get(symbol, 1.0)
                    if CONFIRM_1BAR:
                        pending_confirmations[(symbol, "WASH")] = {
                            "trigger_close": close_p,
                            "score": sc_w,
                            "alert": cand_w,
                            "atr_pct": atr_pct_map.get(symbol, 1.0),
                        }
                    else:
                        ws_l["fired"] = True
                        triggered_today.add(symbol)
                        alerts_found.append((sc_w, cand_w))
            ws_l["prev_c"] = close_p
            ws_l["prev_vwap"] = vwap

            or_l_val = or_low_map.get(symbol, 1e9)
            run_l_val = day_low_map.get(symbol, low_p)
            if (
                ENABLE_SHORT_ORL
                and symbol not in triggered_today
                and symbol not in short_orl_fired
                and SHORT_ORL_START <= t_obj <= SHORT_ORL_CUTOFF
                and or_l_val < 1e8
                and len(cw) >= 10
            ):
                dg_s = ((close_p - prev_close) / prev_close) * 100.0
                dist_low_s = ((close_p - run_l_val) / run_l_val * 100.0) if run_l_val > 0 else 0.0
                sum_15m_turn_s = sum(tw)
                s_open_s = open_price_map.get(symbol, open_p)
                if (
                    -4.5 <= dg_s <= -1.5
                    and close_p < or_l_val
                    and close_p < vwap
                    and close_p < ema5 < ema15
                    and close_p < open_p
                    and close_p < s_open_s
                    and dist_low_s <= 0.35
                    and rvol >= 2.0
                    and sum_15m_turn_s >= 10000000.0
                    and hs.get("bear", False)
                    and close_p <= MAX_ENTRY_PRICE
                ):
                    short_orl_fired.add(symbol)
                    triggered_today.add(symbol)
                    sc_s = abs(dg_s) * math.log10(max(sum_15m_turn_s / 1e6, 1.5)) * (rvol ** 0.5) * 20.0
                    cand_s = SpikeAlert(
                        symbol=symbol,
                        timestamp=bar["timestamp"],
                        current_price=close_p,
                        price_change_pct=dg_s,
                        current_volume=vol,
                        avg_volume=avg_vol,
                        rvol=rvol,
                        buy_ratio=1.0,
                        direction="ORL BREAKDOWN SHORT",
                        is_range_breakout=False,
                    )
                    cand_s.is_short_orl = True
                    cand_s.atr_pct = atr_pct_map.get(symbol, 1.0)
                    if CONFIRM_1BAR:
                        pending_confirmations[(symbol, "SHORT")] = {
                            "trigger_close": close_p,
                            "score": sc_s,
                            "alert": cand_s,
                            "atr_pct": atr_pct_map.get(symbol, 1.0),
                        }
                    else:
                        alerts_found.append((sc_s, cand_s))

            if (
                ENABLE_TOP_GAINER
                and symbol not in top_gainer_fired
                and TOP_GAINER_START <= t_obj <= TOP_GAINER_CUTOFF
                and len(cw) >= 6
                and has_entry_history(minutes, minute, "TOP GAINER SURGE", late=late_session)
            ):
                s_open_t = open_price_map.get(symbol, open_p)
                or_h_t = or_high_map.get(symbol, 0.0)
                open_gap_t = ((s_open_t - prev_close) / prev_close) * 100.0
                intra_g_t = ((close_p - s_open_t) / s_open_t) * 100.0 if s_open_t > 0 else 0.0
                dg_t = ((close_p - prev_close) / prev_close) * 100.0
                dh_t = ((day_high_map[symbol] - close_p) / day_high_map[symbol] * 100.0) if day_high_map[symbol] > 0 else 0.0
                cturn_t = cum_turnover_map.get(symbol, 0.0)
                if (
                    (OPEN_MINUTE not in minutes or open_gap_t <= 6.5)
                    and intra_g_t >= TOP_GAINER_MIN_INTRA_GAIN_PCT
                    and 3.0 <= dg_t <= 10.0
                    and close_p > open_p
                    and close_p > s_open_t
                    and (or_h_t <= 0 or close_p > or_h_t)
                    and (close_p > ema5 > ema15 > vwap)
                    and dh_t <= 0.25
                    and rvol >= 2.0
                    and cturn_t >= TOP_GAINER_MIN_TURNOVER_INR
                    and (not USE_HTF5_FILTER or hs["bull"])
                    and (leaderboard is not None or
                         any(s_nm == symbol for s_nm, _, _ in get_live_top_gainers(TOP_GAINER_MAX_RANK)))
                    and close_p <= MAX_ENTRY_PRICE
                ):
                    sc_t = intra_g_t * math.log10(max(cturn_t / 1e6, 1.5)) * (rvol ** 0.4) * 20.0
                    cand_t = SpikeAlert(
                        symbol=symbol,
                        timestamp=bar["timestamp"],
                        current_price=close_p,
                        price_change_pct=dg_t,
                        current_volume=vol,
                        avg_volume=avg_vol,
                        rvol=rvol,
                        buy_ratio=1.0,
                        direction="TOP GAINER SURGE",
                        is_range_breakout=True,
                    )
                    cand_t.is_top_gainer = True
                    cand_t.trigger_stamp = bar["timestamp"]
                    cand_t.ranked_at_sig = leaderboard is None
                    cand_t.atr_pct = atr_pct_map.get(symbol, 1.0)
                    if CONFIRM_1BAR:
                        pending_confirmations[(symbol, "TOP")] = {
                            "trigger_close": close_p,
                            "score": sc_t,
                            "alert": cand_t,
                            "atr_pct": atr_pct_map.get(symbol, 1.0),
                        }
                    else:
                        cand_t.confirm_turnover_inr = cturn_t
                        alerts_found.append((sc_t, cand_t))

            if ENABLE_HTF_SLEEVE:
                _dg_hl = ((close_p - prev_close) / prev_close) * 100.0
                _ct_hl = cum_turnover_map.get(symbol, 0.0)
                if _ct_hl >= HTF_RANK_MIN_TURN_INR and _dg_hl > 0:
                    htf_lb_snaps.setdefault(bar["timestamp"], {})[symbol] = _dg_hl
                _hs_hl = htf_live_state.setdefault(symbol, {"imp_min": None, "imp_hi": 0.0, "dead": False})
                if not _hs_hl["dead"]:
                    if _hs_hl["imp_min"] is None:
                        if t_obj <= HTF_CUTOFF and _dg_hl >= HTF_MIN_IMPULSE_PCT and _ct_hl >= HTF_MIN_IMPULSE_TURN_INR:
                            _hs_hl["imp_min"] = minute
                            _hs_hl["imp_hi"] = day_high_map.get(symbol, high_p)
                    else:
                        _el_hl = minute - _hs_hl["imp_min"]
                        if t_obj > HTF_CUTOFF or _el_hl >= HTF_MAX_BASE_BARS:
                            _hs_hl["dead"] = True
                        elif close_p < vwap * HTF_VWAP_TOL or (_hs_hl["imp_hi"] > 0 and (_hs_hl["imp_hi"] - low_p) / _hs_hl["imp_hi"] * 100.0 > HTF_MAX_PULLBACK_PCT):
                            _hs_hl["dead"] = True
                        elif _el_hl >= HTF_MIN_BASE_BARS and close_p > _hs_hl["imp_hi"] and close_p > open_p:
                            _hs_hl["dead"] = True
                            if (
                                HTF_MIN_DAY_GAIN_PCT <= _dg_hl <= HTF_MAX_DAY_GAIN_PCT
                                and _ct_hl >= HTF_MIN_BRK_TURN_INR
                                and close_p <= MAX_ENTRY_PRICE
                                and has_entry_history(minutes, minute, "HIGH TIGHT FLAG", late=late_session)
                            ):
                                cand_h = SpikeAlert(
                                    symbol=symbol,
                                    timestamp=bar["timestamp"],
                                    current_price=close_p,
                                    price_change_pct=_dg_hl,
                                    current_volume=vol,
                                    avg_volume=avg_vol,
                                    rvol=rvol,
                                    buy_ratio=1.0,
                                    direction="HIGH TIGHT FLAG",
                                    is_range_breakout=True,
                                )
                                cand_h.is_htf = True
                                cand_h.trigger_stamp = bar["timestamp"]
                                cand_h.htf_risk_inr = HTF_RISK_INR
                                cand_h.htf_sl_pct = HTF_SL_PCT
                                cand_h.htf_trail_drop_pct = HTF_TRAIL_DROP_PCT
                                cand_h.atr_pct = atr_pct_map.get(symbol, 1.0)
                                if CONFIRM_1BAR:
                                    pending_confirmations[(symbol, "HTF")] = {
                                        "trigger_close": close_p,
                                        "score": _dg_hl * 10.0,
                                        "alert": cand_h,
                                        "atr_pct": atr_pct_map.get(symbol, 1.0),
                                    }
                                else:
                                    cand_h.confirm_turnover_inr = _ct_hl
                                    alerts_found.append((_dg_hl * 10.0, cand_h))
                        elif _el_hl < HTF_MIN_BASE_BARS and high_p > _hs_hl["imp_hi"]:
                            _hs_hl["imp_hi"] = high_p

            if (
                ENABLE_TOP_LOSER
                and symbol not in top_loser_fired
                and TOP_LOSER_START <= t_obj <= TOP_LOSER_CUTOFF
                and len(cw) >= 6
            ):
                s_open_tl = open_price_map.get(symbol, open_p)
                or_l_tl = or_low_map.get(symbol, 1e9)
                open_gap_tl = ((s_open_tl - prev_close) / prev_close) * 100.0
                intra_g_tl = ((close_p - s_open_tl) / s_open_tl) * 100.0 if s_open_tl > 0 else 0.0
                dg_tl = ((close_p - prev_close) / prev_close) * 100.0
                d_low_tl = day_low_map.get(symbol, low_p)
                dl_tl = ((close_p - d_low_tl) / d_low_tl * 100.0) if d_low_tl > 0 else 0.0
                cturn_tl = cum_turnover_map.get(symbol, 0.0)
                if (
                    open_gap_tl >= -6.5
                    and intra_g_tl <= -TOP_LOSER_MIN_INTRA_DROP_PCT
                    and -10.0 <= dg_tl <= -3.0
                    and close_p < open_p
                    and close_p < s_open_tl
                    and (or_l_tl < 1e8 and close_p < or_l_tl)
                    and (close_p < ema5 < ema15 < vwap)
                    and dl_tl <= 0.25
                    and rvol >= 2.0
                    and cturn_tl >= TOP_LOSER_MIN_TURNOVER_INR
                    and hs.get("bear", False)
                    and any(s_nm == symbol for s_nm, _, _ in get_live_top_losers(TOP_LOSER_MAX_RANK))
                    and close_p <= MAX_ENTRY_PRICE
                ):
                    sc_tl = abs(intra_g_tl) * math.log10(max(cturn_tl / 1e6, 1.5)) * (rvol ** 0.4) * 20.0
                    cand_tl = SpikeAlert(
                        symbol=symbol,
                        timestamp=bar["timestamp"],
                        current_price=close_p,
                        price_change_pct=dg_tl,
                        current_volume=vol,
                        avg_volume=avg_vol,
                        rvol=rvol,
                        buy_ratio=1.0,
                        direction="TOP LOSER SHORT",
                        is_range_breakout=False,
                    )
                    cand_tl.is_short_orl = True
                    cand_tl.is_top_loser = True
                    cand_tl.ranked_at_sig = True
                    cand_tl.atr_pct = atr_pct_map.get(symbol, 1.0)
                    if CONFIRM_1BAR:
                        pending_confirmations[(symbol, "TOP_L")] = {
                            "trigger_close": close_p,
                            "score": sc_tl,
                            "alert": cand_tl,
                            "atr_pct": atr_pct_map.get(symbol, 1.0),
                        }
                    else:
                        alerts_found.append((sc_tl, cand_tl))

            if (
                ENABLE_VREV_THRUST
                and symbol not in vrev_fired
                and VREV_START <= t_obj <= VREV_CUTOFF
                and len(cw) >= 10
            ):
                s_open_vr = open_price_map.get(symbol, open_p)
                dg_vr = ((close_p - prev_close) / prev_close) * 100.0
                d_low_vr = day_low_map.get(symbol, low_p)
                min_dg_vr = ((d_low_vr - prev_close) / prev_close) * 100.0
                dh_vr = ((day_high_map[symbol] - close_p) / day_high_map[symbol] * 100.0) if day_high_map[symbol] > 0 else 0.0
                cturn_vr = cum_turnover_map.get(symbol, 0.0)
                if (
                    (min_dg_vr <= -2.0 or dg_vr >= 1.5)
                    and -1.0 <= dg_vr <= 6.0
                    and close_p > vwap
                    and (close_p > ema5 > ema15)
                    and close_p > open_p
                    and close_p > s_open_vr
                    and dh_vr <= 0.30
                    and rvol >= 2.0
                    and cturn_vr >= 15000000.0
                    and (not USE_HTF5_FILTER or hs["bull"])
                    and close_p <= MAX_ENTRY_PRICE
                ):
                    sc_vr = (abs(min_dg_vr) + max(dg_vr, 0.5)) * math.log10(max(cturn_vr / 1e6, 1.5)) * (rvol ** 0.4) * 15.0
                    cand_vr = SpikeAlert(
                        symbol=symbol,
                        timestamp=bar["timestamp"],
                        current_price=close_p,
                        price_change_pct=dg_vr,
                        current_volume=vol,
                        avg_volume=avg_vol,
                        rvol=rvol,
                        buy_ratio=1.0,
                        direction="VREV THRUST LONG",
                        is_range_breakout=False,
                    )
                    cand_vr.is_pm_wash = True
                    cand_vr.is_vrev = True
                    cand_vr.atr_pct = atr_pct_map.get(symbol, 1.0)
                    if CONFIRM_1BAR:
                        pending_confirmations[(symbol, "VREV")] = {
                            "trigger_close": close_p,
                            "score": sc_vr,
                            "alert": cand_vr,
                            "atr_pct": atr_pct_map.get(symbol, 1.0),
                        }
                    else:
                        vrev_fired.add(symbol)
                        alerts_found.append((sc_vr, cand_vr))

            if symbol in triggered_today or not (ENTRY_START <= t_obj < ENTRY_CUTOFF) or len(cw) < TREND_WINDOW + 1:
                continue

            if not has_entry_history(minutes, minute, "GRADUAL CLIMBER", late=late_session):
                continue
            day_gain_pct = ((close_p - prev_close) / prev_close) * 100.0
            climb_15m_pct = ((cw[-1] - cw[0]) / cw[0]) * 100.0
            path_len = sum(abs(cw[i] - cw[i - 1]) for i in range(1, len(cw)))
            net_move = cw[-1] - cw[0]
            smoothness = (net_move / path_len) if path_len > 0 else 0.0

            avg_15m_rvol = sum(rw) / len(rw)
            sum_15m_turn = sum(tw)
            dist_from_high_pct = ((day_high_map[symbol] - close_p) / day_high_map[symbol] * 100.0) if day_high_map[symbol] > 0 else 0.0
            or_h = or_high_map.get(symbol, 0.0)
            s_open = open_price_map.get(symbol, open_p)

            if (
                (OPEN_MINUTE not in minutes or ((s_open - prev_close) / prev_close) * 100.0 >= MIN_OPENING_GAP_PCT)
                and close_p > open_p
                and close_p > s_open
                and (((close_p - s_open) / s_open) * 100.0) >= MIN_INTRADAY_GAIN_PCT
                and (or_h <= 0 or close_p > or_h)
                and (close_p > ema5 > ema15 > vwap)
                and MIN_DAY_GAIN_PCT <= day_gain_pct <= MAX_DAY_GAIN_PCT
                and MIN_15M_CLIMB_PCT <= climb_15m_pct <= MAX_15M_CLIMB_PCT
                and smoothness >= MIN_SMOOTHNESS
                and close_p <= MAX_ENTRY_PRICE
                and (((close_p - vwap) / vwap) * 100.0) <= MAX_VWAP_EXT_PCT
                and dist_from_high_pct <= MAX_DIST_FROM_HIGH_PCT
                and MIN_15M_AVG_RVOL <= avg_15m_rvol <= MAX_15M_AVG_RVOL
                and sum_15m_turn >= MIN_15M_TURNOVER_INR
                and min(list(cw)[5:]) > min(list(cw)[:5])
                and (not USE_HTF5_FILTER or hs["bull"])
            ):
                mins_from_open = max((t_obj.hour * 60 + t_obj.minute) - (9 * 60 + 15), 1)
                runway_mult = 120.0 / (mins_from_open + 60.0)
                liq_mult = math.log10(max(sum_15m_turn / 1000000.0, 1.5))
                score = (day_gain_pct ** 1.0) * (climb_15m_pct ** 1.6) * (smoothness ** 1.6) * (avg_15m_rvol ** 0.3) * runway_mult * liq_mult * 10.0
                if score < MIN_SCORE:
                    continue
                candidate = SpikeAlert(
                    symbol=symbol,
                    timestamp=bar["timestamp"],
                    current_price=close_p,
                    price_change_pct=day_gain_pct,
                    current_volume=vol,
                    avg_volume=avg_vol,
                    rvol=avg_15m_rvol,
                    buy_ratio=smoothness,
                    direction="GRADUAL CLIMBER",
                    is_range_breakout=True,
                )
                candidate.atr_pct = atr_pct_map.get(symbol, 1.0)
                if CONFIRM_1BAR:
                    pending_confirmations[(symbol, "VOL")] = {
                        "trigger_close": close_p,
                        "score": score,
                        "alert": candidate,
                        "atr_pct": atr_pct_map.get(symbol, 1.0),
                    }
                else:
                    candidate.confirm_turnover_inr = cum_turnover_map.get(symbol, 0.0)
                    triggered_today.add(symbol)
                    alerts_found.append((score, candidate))
        return alerts_found

    def get_live_top_losers(top_n: int = 5) -> list[tuple[str, float, float]]:
        laggards = []
        for s, prev_c in prev_close_map.items():
            ltp_v = last_ltp.get(s, 0.0)
            ct_v = cum_turnover_map.get(s, 0.0)
            if prev_c > 0 and 0 < ltp_v < prev_c and ct_v >= 10000000.0:
                laggards.append((s, ((ltp_v - prev_c) / prev_c) * 100.0, ct_v))
        laggards.sort(key=lambda x: x[1])
        return laggards[:top_n]

    def update_min_breadth(now_t_obj, b_ratio_v: float, b_tot_v: int) -> float:
        if b_tot_v >= 100 and now_t_obj >= MARKET_OPEN:
            breadth_history[minute_number(now_t_obj)] = b_ratio_v
        if now_t_obj >= dtime(9, 30) and b_tot_v >= 100 and b_ratio_v < breadth_state["min_today"]:
            breadth_state["min_today"] = b_ratio_v
        return breadth_state["min_today"]

    def get_breadth_slope_15m(now_t_obj, cur_b_ratio: float, cur_b_tot: int) -> float:
        if cur_b_tot < 100 or not breadth_history:
            return 0.0
        cur_m = minute_number(now_t_obj)
        target_m = max(OPEN_MINUTE, cur_m - 15)
        ref_b = breadth_history.get(target_m)
        if ref_b is None:
            prior = [m for m in breadth_history if m <= target_m]
            if prior:
                ref_b = breadth_history[max(prior)]
            else:
                earlier = [m for m in breadth_history if m <= cur_m - 5]
                if not earlier:
                    return 0.0
                ref_b = breadth_history[min(earlier)]
        return cur_b_ratio - ref_b

    def get_live_top_gainers(top_n: int = 5) -> list[tuple[str, float, float]]:
        leaders = []
        for s, prev_c in prev_close_map.items():
            ltp_v = last_ltp.get(s, 0.0)
            ct_v = cum_turnover_map.get(s, 0.0)
            st_b = builder.state.get(s)
            if st_b and not st_b.get("partial", True):
                ct_v += ltp_v * max(0, st_b.get("cum_vol", 0) - st_b.get("start_vol", 0))
            if prev_c > 0 and ltp_v > prev_c and ct_v >= 10000000.0:
                leaders.append((s, ((ltp_v - prev_c) / prev_c) * 100.0, ct_v))
        leaders.sort(key=lambda x: x[1], reverse=True)
        return leaders[:top_n]

    def get_live_market_breadth() -> tuple[float, int, int]:
        total = green = 0
        clock = now_ist()
        for s, prev_c in prev_close_map.items():
            ltp_v = last_ltp.get(s, 0.0)
            if PAPER_SESSION and (s not in last_seen or (clock - last_seen[s]).total_seconds() > 60):
                continue
            if prev_c > 0 and ltp_v > 0:
                total += 1
                if ltp_v > prev_c:
                    green += 1
        return ((green / total) if total > 0 else 1.0), green, total

    def get_live_gain_map() -> dict[str, float]:
        gm = {}
        for s, prev_c in prev_close_map.items():
            ltp_v = last_ltp.get(s, 0.0)
            if prev_c > 0 and ltp_v > 0:
                gm[s] = ((ltp_v - prev_c) / prev_c) * 100.0
        return gm

    def execute_ranked_alerts(scored_alerts: list):
        """Deduplicates by symbol, sorts descending by Score, and buys if slot & daily limits allow."""
        if not scored_alerts:
            return
        now_t = now_ist()
        b_ratio, b_grn, b_tot = get_live_market_breadth()
        if PAPER_SESSION and b_tot < max(1, math.ceil(len(symbols_list)*0.80)):
            print(f"[PAPER] Only {b_tot}/{len(symbols_list)} symbols with prices and previous closes. Skipping entries.")
            return
        min_b_today = update_min_breadth(now_t.time(), b_ratio, b_tot)
        batch_t = min((_parse_bar_time(al.timestamp) for _, al in scored_alerts if _parse_bar_time(al.timestamp)), default=now_t.time())
        req_b = EARLY_MIN_MARKET_BREADTH_PCT if batch_t <= dtime(9, 21) else MIN_MARKET_BREADTH_PCT
        cushioned_weak_brd = (
            b_tot >= 100
            and hasattr(trader, "is_cushioned_weak_breadth")
            and trader.is_cushioned_weak_breadth(b_ratio, b_tot)
        )
        eligible = []
        for sc_a, al_a in scored_alerts:
            if PAPER_SESSION:
                # The confirmed minute is frozen for the whole universe, regardless of socket order.
                breadth = leaderboard.breadth.get(al_a.timestamp)
                if not recovery_allows_entry(trader.sl_today, breadth):
                    status = f"{breadth:.1%} green" if breadth is not None else "incomplete coverage"
                    print(f"[PAPER] Skipped {al_a.symbol} after stop. {status}, need {RECOVERY_BREADTH:.0%} green.")
                    continue
                if not profit_allows_entry(trader.realized_net_today, trader.base_capital, breadth):
                    status = f"{breadth:.1%} green" if breadth is not None else "incomplete coverage"
                    print(f"[PAPER] Skipped {al_a.symbol} after profit. {status}, need {PROFIT_BREADTH:.0%} green.")
                    continue
            else:
                rec_breadth = b_ratio if b_tot >= 100 else None
                if not recovery_allows_entry(getattr(trader, "sl_today", 0), rec_breadth):
                    status = f"{rec_breadth:.1%} green" if rec_breadth is not None else f"incomplete coverage ({b_tot}/{len(symbols_list)})"
                    print(f"[LIVE] Skipped {al_a.symbol} after stop. {status}, need {RECOVERY_BREADTH:.0%} green.")
                    continue
                prof_breadth = b_ratio if b_tot >= max(1, math.ceil(len(symbols_list) * 0.80)) else None
                if not profit_allows_entry(
                    getattr(trader, "realized_net_today", 0.0),
                    getattr(trader, "strategy_equity", getattr(trader, "base_capital", BASE_CAPITAL)),
                    prof_breadth,
                ):
                    status = f"{prof_breadth:.1%} green" if prof_breadth is not None else f"incomplete coverage ({b_tot}/{len(symbols_list)})"
                    print(f"[LIVE] Skipped {al_a.symbol} after profit. {status}, need {PROFIT_BREADTH:.0%} green.")
                    continue
            if getattr(al_a, "is_top_loser", False):
                if not ENABLE_TOP_LOSER or now_t.time() > dtime(13, 33) or al_a.symbol in top_loser_fired:
                    continue
                if getattr(trader, "short_trades_today", 0) >= MAX_SHORT_TRADES_PER_DAY:
                    continue
                if getattr(trader, "trades_today", 0) > 0 and getattr(trader, "realized_pnl_today", 0.0) >= RECOV_UNLOCK_MAX_REALIZED_INR:
                    continue
                if b_tot >= 100 and b_ratio > TOP_LOSER_MAX_BREADTH_PCT:
                    continue
                if not getattr(al_a, "ranked_at_sig", False):
                    los_syms = {s_nm for s_nm, _, _ in get_live_top_losers(TOP_LOSER_MAX_RANK)}
                    if al_a.symbol not in los_syms:
                        continue
                eligible.append((sc_a, al_a))
            elif getattr(al_a, "is_short_orl", False):
                if not ENABLE_SHORT_ORL or now_t.time() > dtime(13, 33) or sc_a < SHORT_MIN_SCORE:
                    continue
                if getattr(trader, "short_trades_today", 0) >= MAX_SHORT_TRADES_PER_DAY:
                    continue
                if b_tot >= 100 and not (SHORT_MIN_MARKET_BREADTH_PCT <= b_ratio < SHORT_MAX_MARKET_BREADTH_PCT):
                    continue
                eligible.append((sc_a, al_a))
            elif getattr(al_a, "is_vrev", False):
                if not ENABLE_VREV_THRUST or now_t.time() > dtime(14, 17):
                    continue
                if getattr(trader, "trades_today", 0) > 0 and getattr(trader, "realized_pnl_today", 0.0) >= RECOV_UNLOCK_MAX_REALIZED_INR:
                    continue
                if not (min_b_today < VREV_MAX_MIN_BREADTH_PCT and b_tot >= 100 and b_ratio >= min_b_today + VREV_MIN_BREADTH_THRUST_PCT):
                    continue
                eligible.append((sc_a, al_a))
            elif getattr(al_a, "is_pm_wash", False):
                if not ENABLE_PM_WASH_REV or now_t.time() > dtime(14, 28):
                    continue
                if getattr(trader, "trades_today", 0) > 0:
                    continue
                if b_tot >= 100 and not (WASH_MIN_BREADTH_PCT <= b_ratio < MIN_MARKET_BREADTH_PCT):
                    continue
                eligible.append((sc_a, al_a))
            elif getattr(al_a, "is_htf", False):
                al_a.is_exc = False
                if not ENABLE_HTF_SLEEVE or now_t.time() > dtime(12, 3):
                    continue
                if getattr(trader, "htf_trades_today", 0) >= HTF_MAX_TRADES_PER_DAY:
                    continue
                if getattr(trader, "realized_net_today", 0.0) > 0.0:
                    continue
                _htf_b = (leaderboard.breadth.get(al_a.timestamp) if (PAPER_SESSION and leaderboard is not None) else None)
                if _htf_b is None:
                    _htf_b = b_ratio if b_tot >= 100 else None
                _htf_red_ok = (_htf_b is not None and _htf_b < HTF_MAX_BREADTH_PCT)
                _htf_post_ok = (
                    HTF_ENABLE_POST_BASE_NON_GREEN
                    and getattr(trader, "trades_today", 0) > 0
                    and getattr(trader, "realized_net_today", 0.0) <= 0.0
                )
                if not (_htf_red_ok or _htf_post_ok):
                    continue
                _sl_done = getattr(trader, "sl_today", 0)
                al_a.htf_risk_inr = HTF_POST_SL_RISK_INR if _sl_done > 0 else HTF_RISK_INR
                _htf_why = "RED<40%" if _htf_red_ok else f"POST-BASE(sl={_sl_done})"
                print(f"\n  --> [[HTF] ARMED: {al_a.symbol} | {_htf_why} | risk=₹{al_a.htf_risk_inr:,.0f}]")
                _snap_h = htf_lb_snaps.get(getattr(al_a, "trigger_stamp", ""), {})
                _top_h = [s_nm for s_nm, _ in sorted(_snap_h.items(), key=lambda kv: kv[1], reverse=True)[:HTF_MAX_RANK]]
                if al_a.symbol not in _top_h:
                    continue
                eligible.append((sc_a, al_a))
            elif getattr(al_a, "is_top_gainer", False):
                al_a.is_exc = False
                if not ENABLE_TOP_GAINER or now_t.time() > dtime(11, 3) or al_a.symbol in top_gainer_fired:
                    continue
                _cat_top = catalyst_engine.get_catalyst(al_a.symbol, now_t) if (ENABLE_P8_CATALYST and catalyst_engine is not None) else None
                if TOP_GAINER_MIN_BREADTH_PCT > 0 and b_tot >= 100 and b_ratio < TOP_GAINER_MIN_BREADTH_PCT and not _cat_top:
                    print(f"\n  --> [[TOP] CRASH BREADTH STAND-DOWN: {b_ratio:.1%} ({b_grn}/{b_tot} green) < {TOP_GAINER_MIN_BREADTH_PCT:.0%}]")
                    continue
                if getattr(trader, "trades_today", 0) > 0:
                    std_sec_ok = (
                        al_a.rvol >= 4.0
                        and al_a.price_change_pct <= 9.5
                        and sc_a >= 400.0
                        and al_a.current_price >= 100.0
                        and (dtime(10, 15) <= (_parse_bar_time(al_a.timestamp) or now_t.time()) <= dtime(13, 15))
                    )
                    if not (std_sec_ok or cushioned_weak_brd):
                        continue
                    al_a.is_exc = (not std_sec_ok) and cushioned_weak_brd
                if not ENABLE_STANDALONE_TOP_SLEEVE:
                    if leaderboard is None:
                        continue
                    al_a.rising = leaderboard.signal(al_a.symbol, al_a.trigger_stamp, al_a.timestamp,
                                                    trader.trades_today)
                    if al_a.rising is None:
                        continue
                else:
                    if leaderboard is not None:
                        rank = leaderboard.ranks.get(al_a.trigger_stamp, {}).get(al_a.symbol)
                        al_a.ranked_at_sig = rank is not None and rank <= TOP_GAINER_MAX_RANK
                    if not getattr(al_a, "ranked_at_sig", False):
                        # Use completed snapshots for both TOP entry paths.
                        # Only the first entry can use completed ranks 6 through 15.
                        if leaderboard is None:
                            continue
                        al_a.rising = leaderboard.signal(al_a.symbol, al_a.trigger_stamp, al_a.timestamp,
                                                        trader.trades_today)
                        if al_a.rising is None:
                            continue
                eligible.append((sc_a, al_a))
            elif getattr(al_a, "is_stair", False):
                al_a.is_exc = False
                if not ENABLE_STAIR_SLEEVE or now_t.time() > dtime(14, 32):
                    continue
                if b_tot >= 100 and b_ratio < STAIR_MIN_BREADTH_PCT:
                    print(f"\n  --> [[STAIR] BREADTH STAND-DOWN: {al_a.symbol} ({b_ratio:.1%} < {STAIR_MIN_BREADTH_PCT:.0%})]")
                    continue
                eligible.append((sc_a, al_a))
            else:
                al_a.is_exc = False
                if now_t.time() >= dtime(12, 32):
                    continue
                if MIN_MARKET_BREADTH_PCT > 0 and b_tot >= 100 and b_ratio < req_b:
                    _cat_hit = catalyst_engine.get_catalyst(al_a.symbol, now_t) if (ENABLE_P8_CATALYST and catalyst_engine is not None) else None
                    if al_a.direction == "GRADUAL CLIMBER" and b_ratio >= VOL_TOP5_BYPASS_MIN_BREADTH and any(s_nm == al_a.symbol for s_nm, _, _ in get_live_top_gainers(TOP_GAINER_MAX_RANK)):
                        print(f"\n  --> [TOP-{TOP_GAINER_MAX_RANK} LEADER BYPASS: {al_a.symbol} (Breadth {b_ratio:.1%} >= {VOL_TOP5_BYPASS_MIN_BREADTH:.0%})]")
                    elif _cat_hit is not None:
                        print(f"\n  --> [FILING CATALYST BYPASS: {al_a.symbol} (Breadth {b_ratio:.1%} < {req_b:.0%}) | {_cat_hit[1][:55]}]")
                    elif al_a.direction == "GRADUAL CLIMBER" and cushioned_weak_brd:
                        al_a.is_exc = True
                    else:
                        print(f"\n  --> [MARKET BREADTH STAND-DOWN: {b_ratio:.1%} ({b_grn}/{b_tot} green) < {req_b:.0%}]")
                        continue
                eligible.append((sc_a, al_a))
        if not eligible:
            return
        scored_alerts = eligible

        def _sleeve_prio(al_obj):
            if getattr(al_obj, "is_htf", False):
                return 4
            if getattr(al_obj, "is_stair", False):
                return 3
            if getattr(al_obj, "is_top_loser", False) or getattr(al_obj, "is_vrev", False):
                return 2
            if getattr(al_obj, "is_top_gainer", False):
                return 1
            return 0

        best_by_sym = {}
        for score, alert in scored_alerts:
            if alert.symbol not in best_by_sym or (_sleeve_prio(alert), -score) < (_sleeve_prio(best_by_sym[alert.symbol][1]), -best_by_sym[alert.symbol][0]):
                best_by_sym[alert.symbol] = (score, alert)

        ranked = sorted(best_by_sym.values(), key=lambda x: (_sleeve_prio(x[1]), -x[0]))
        b_slope15 = get_breadth_slope_15m(now_t.time(), b_ratio, b_tot)
        live_gm = get_live_gain_map() if (ENABLE_BREADTH_SECTOR_SIZING and catalyst_engine is not None) else None

        print(f"\n[>>> BUY VOLUME SURGE @ {now_t.strftime('%H:%M:%S')} ({len(ranked)} qualified | dBrd15: {b_slope15:+.1%}) <<<]")
        for rank_idx, (score, alert) in enumerate(ranked, 1):
            hot_sec = catalyst_engine.get_hot_sector(alert.symbol, live_gm) if live_gm is not None else None
            a3_half = bool(
                ENABLE_BREADTH_SECTOR_SIZING
                and b_tot >= 100
                and b_slope15 < BREADTH_SLOPE15_HALF_THRESHOLD
                and not hot_sec
            )
            alert.breadth_sector_half = a3_half
            alert.breadth_sector_slot_mult = BREADTH_SECTOR_SLOT_MULT
            alert.breadth_slope15 = b_slope15
            alert.hot_sector = hot_sec or ""
            affordable = alert.current_price <= SLOT_AMOUNT
            exc_note = " [EXC]" if getattr(alert, "is_exc", False) else ""
            a3_tag = f" [A3-50% | dBrd15 {b_slope15:+.1%}]" if a3_half else (f" [HOT:{hot_sec}]" if hot_sec else "")
            tag_note = f"{exc_note}{a3_tag}" if affordable else f"{exc_note}{a3_tag} [SKIPPED BUY: Price ₹{alert.current_price:,.2f} > ₹{SLOT_AMOUNT:,.0f} slot]"
            print(
                f"  #{rank_idx:<2} {alert.symbol:<12} | ₹{alert.current_price:>8.2f} "
                f"| DayGain: {alert.price_change_pct:+6.2f}% | RVOL: {alert.rvol:6.2f}x "
                f"| Smooth: {alert.buy_ratio:4.0%} | Score: {score:8.2f}{tag_note}"
            )
            if ENABLE_EXHAUSTION_FILTER:
                _exh_info = exhaustion_map.get(alert.symbol)
                if _exh_info and _exh_info[2]:
                    if alert.symbol not in _exh_logged:
                        _exh_logged.add(alert.symbol)
                        print(f"[EXH-SKIP] {alert.symbol} {alert.direction} | {_exh_info[2]}", flush=True)
                    continue
            display_alert(alert)
            if affordable:
                _mode_tag = "PAPER" if PAPER_SESSION else "LIVE"
                stamp = datetime.fromisoformat(alert.timestamp).replace(tzinfo=None)
                _now_naive = now_t.replace(tzinfo=None)
                elapsed = (_now_naive - stamp).total_seconds()
                ready = has_entry_history(
                    seen_minutes.get(alert.symbol, ()), minute_number(stamp), alert.direction,
                    late=late_session, confirmed=CONFIRM_1BAR,
                )
                _ls = last_seen.get(alert.symbol)
                _ls_naive = _ls.replace(tzinfo=None) if _ls is not None else None
                _quote_age = (_now_naive - _ls_naive).total_seconds() if _ls_naive is not None else 999.0
                if not 60 <= elapsed < 120 or not ready or _ls_naive is None or _quote_age > 15:
                    print(
                        f"[{_mode_tag}] Skipped {alert.symbol} due to a gap or stale quote "
                        f"(ready={ready}, elapsed={elapsed:.1f}s, quote_age={_quote_age:.1f}s).",
                        flush=True,
                    )
                    continue
                if (getattr(alert, "is_short_orl", False) or getattr(alert, "is_top_loser", False)
                        or alert.direction not in {"OPENING GAP SURGE", "GRADUAL CLIMBER",
                                                    "TOP GAINER SURGE", "PM WASHOUT RECLAIM", "HIGH TIGHT FLAG"}):
                    print(f"[{_mode_tag}] Skipped {alert.symbol} due to blocked direction ({alert.direction}).", flush=True)
                    continue
                _fill_px = last_ltp.get(alert.symbol, alert.current_price)
                if not _fill_px or not math.isfinite(_fill_px) or not (0 < _fill_px <= MAX_ENTRY_PRICE):
                    print(f"[{_mode_tag}] Skipped {alert.symbol} due to invalid/capped fill price ({_fill_px}).", flush=True)
                    continue
                if getattr(alert, "rising", None) and trader.trades_today:
                    continue
                if alert.direction in ("TOP GAINER SURGE", "GRADUAL CLIMBER") and MAX_MOM_TURNOVER_CR > 0:
                    _turn_inr = getattr(alert, "confirm_turnover_inr", None)
                    if _turn_inr is None:
                        _turn_inr = cum_turnover_map.get(alert.symbol, 0.0)
                    _turn_cr = _turn_inr / 1e7
                    if _turn_cr > MAX_MOM_TURNOVER_CR:
                        if ENFORCE_MOM_TURNOVER_CAP:
                            print(
                                f"[{_mode_tag}] [TURN-SKIP] {alert.symbol} {alert.direction} "
                                f"| cum_turn=₹{_turn_cr:.1f}Cr > ₹{MAX_MOM_TURNOVER_CR:.0f}Cr",
                                flush=True,
                            )
                            continue
                        if (alert.symbol not in _turn_shadow_logged
                                and alert.symbol not in getattr(trader, "open_positions", {})
                                and alert.symbol not in getattr(trader, "traded_syms_today", set())):
                            _turn_shadow_logged.add(alert.symbol)
                            _slot_st = "OPEN" if not getattr(trader, "open_positions", {}) else "BUSY"
                            print(
                                f"[{_mode_tag}] [TURN-SHADOW] WOULD SKIP {alert.symbol} {alert.direction} "
                                f"| cum_turn=₹{_turn_cr:.1f}Cr > ₹{MAX_MOM_TURNOVER_CR:.0f}Cr "
                                f"| slot={_slot_st} trades={getattr(trader, 'trades_today', 0)} "
                                f"sl={getattr(trader, 'sl_today', 0)} (ENFORCE=False)",
                                flush=True,
                            )
                entered = trader.evaluate_entry(
                    alert,
                    fill_price=_fill_px,
                    fill_time=now_t.strftime("%Y-%m-%d %H:%M:%S"),
                    is_exc=bool(getattr(alert, "is_exc", False)),
                )
                if entered or alert.symbol in getattr(trader, "open_positions", {}):
                    if entered and late_session:
                        mode_tag = "PAPER" if PAPER_SESSION else "LIVE"
                        e_time = entered["entry_time"] if isinstance(entered, dict) else entered.entry_time
                        print(f"[{mode_tag}] Late-start fill {alert.symbol} at {e_time}", flush=True)
                    if entered and getattr(alert, "rising", None):
                        log_dir = trader.log_file.parent if hasattr(trader, "log_file") else (BASE_DIR / "logs" / f"live_{today_str}")
                        record_rising_entry(log_dir, alert, entered)
                    if getattr(alert, "is_top_gainer", False):
                        top_gainer_fired.add(alert.symbol)
                    if getattr(alert, "is_top_loser", False):
                        top_loser_fired.add(alert.symbol)

    def persist_completed(now, flush: bool = True):
        for symbol, bars in builder.sweep(now):
            append_live_bars(symbol, bars)
        if flush:
            flush_hdfc_cache()

    async def housekeeping():
        global _last_hb_mono
        beat = 0
        close_saved = False
        while not shutdown.is_set():
            await asyncio.sleep(0.25)
            now_ = now_ist()
            t = now_.time()
            try:
                if t >= MARKET_CLOSE and not close_saved:
                    persist_completed(now_)
                    close_saved = True
                    if PAPER_SESSION and trader.open_positions:
                        print("[!] Missing 15:29 quote. Last known price used. Exclude this fill from performance review.")
                        trader.close_all_positions(current_prices=last_ltp,reason="EOD_1530_FALLBACK")
                    if RECORD_ONLY or PAPER_SESSION:
                        shutdown.set()
                    print("[+] InvestRight close sweep saved. Only observed minutes were recorded.", flush=True)
                    if RECORD_ONLY or PAPER_SESSION:
                        from historical_loader import report_coverage
                        report_coverage(symbols_list, today_str)
                        if PAPER_SESSION:
                            save_gainer_review(trader.log_file.parent, symbols_list, prev_close_map,
                                               last_ltp, last_seen, trader.traded_syms_today, today_str)
                        return
                if RECORD_ONLY:
                    if t >= MARKET_CLOSE:
                        shutdown.set()
                        return
                    if t >= MARKET_OPEN:
                        persist_completed(now_, flush=False)
                    beat += 1
                    if beat % 120 == 0:
                        active = sum(st["ticks"] > 0 for st in builder.state.values())
                        print(f"[*] {now_:%H:%M:%S} IST  quotes {stats['quotes']:,}  "
                              f"symbols seen this minute {active}/{len(all_tokens)}  "
                              f"errors {stats['errors']}", flush=True)
                    continue
                if dtime(9, 14, 50) <= t < MARKET_OPEN and not state["preopen_previewed"]:
                    state["preopen_previewed"] = True
                    preview = scan_preopen_gappers(now_, mark_triggered=False)
                    if preview:
                        print(f"\n[*] Pre-Open Equilibrium Gappers ({len(preview)} qualified):")
                        for idx, (_, a) in enumerate(preview[:5], 1):
                            print(f"    #{idx} {a.symbol:<12} | IEP ₹{a.current_price:>8.2f} | Gap: {a.price_change_pct:+6.2f}% | Vol: {a.current_volume:,}")

                if ENABLE_OPENING_GAP and MARKET_OPEN <= t < dtime(9, 15, 10) and not state["preopen_executed"]:
                    state["preopen_executed"] = True
                    gappers = scan_preopen_gappers(now_, mark_triggered=True)
                    if gappers:
                        execute_ranked_alerts(gappers)

                # Automated EOD square-off at 15:29 IST (1m before NSE 15:30 close) so trades do not carry overnight
                if t >= dtime(15, 29) and getattr(trader, "open_positions", None):
                    if PAPER_SESSION:
                        for held in list(trader.open_positions):
                            if held in last_seen and last_seen[held].time() >= dtime(15, 29):
                                trader.close_all_positions(current_prices=last_ltp, reason="EOD_1529_EXIT")
                                break

                    else:
                        trader.close_all_positions(current_prices=last_ltp, reason="EOD_1529_EXIT")
                if MARKET_OPEN <= t < MARKET_CLOSE:
                    for symbol, bars in builder.sweep(now_):
                        pending_alerts.extend(collect_alerts(symbol, bars))

                    if pending_stair_cands and stair_tracker is not None and catalyst_engine is not None:
                        ready_st, keep_st = [], []
                        for queued_at, sc_cand in pending_stair_cands:
                            n_ret = len(stair_tracker._ret30_by_ts.get(sc_cand["ts"], {}))
                            if n_ret >= 50 or (now_ - queued_at).total_seconds() >= 2.5:
                                ready_st.append(sc_cand)
                            else:
                                keep_st.append((queued_at, sc_cand))
                        pending_stair_cands[:] = keep_st
                        if ready_st:
                            live_gm = get_live_gain_map()
                            for sc_cand in ready_st:
                                fc = stair_tracker.finalize_rs30(sc_cand)
                                if fc is None:
                                    continue
                                s_nm = fc["symbol"]
                                c_hit = catalyst_engine.get_catalyst(s_nm, now_) if ENABLE_P8_CATALYST else None
                                sec_hit = catalyst_engine.get_hot_sector(s_nm, live_gm)
                                if not (c_hit or sec_hit):
                                    continue
                                why_s = f"SEC:{sec_hit}" if sec_hit else f"FILING:{c_hit[1][:45]}"
                                print(f"\n  --> [[STAIR] CONFLUENCE MATCH: {s_nm} | RS30 {fc['rs30']:+.1f}% | 5mRV {fc['rvol_5m']:.1f}x | {why_s}]")
                                st_al = SpikeAlert(
                                    symbol=s_nm,
                                    timestamp=fc["ts"],
                                    current_price=fc["price"],
                                    price_change_pct=fc["day_gain_pct"],
                                    current_volume=0,
                                    avg_volume=0.0,
                                    rvol=fc["rvol_5m"],
                                    buy_ratio=1.0,
                                    direction="STAIRCASE RS BREAKOUT",
                                    is_range_breakout=True,
                                )
                                st_al.is_stair = True
                                st_al.atr_pct = fc["atr_pct"]
                                pending_alerts.append((fc["score"], st_al))
                            stair_tracker.prune_old_ret30(keep_last=5)

                    # Freeze the entire cross-section together. On-tick callbacks arrive in socket order.
                    if leaderboard is not None and now_.second >= 2:
                        cutoff = (now_ - timedelta(minutes=1)).strftime("%Y-%m-%d %H:%M:00")
                        leaderboard.finalize(cutoff)
                    # Allow two seconds for new-minute ticks across all sockets.
                    if pending_alerts and (leaderboard is None or now_.second >= 2):
                        batch = list(pending_alerts)
                        pending_alerts.clear()
                        execute_ranked_alerts(batch)

                beat += 1
                _hb_now = time.monotonic()
                if _hb_now - _last_hb_mono >= 10.0:
                    _last_hb_mono = _hb_now
                    open_pos = getattr(trader, "open_positions", {})
                    mtm = 0.0
                    for s, p in open_pos.items():
                        if isinstance(p, dict):
                            ltp_val = last_ltp.get(s, p.get("last_price", p.get("entry_price", 0.0)))
                            ep_m = p.get("entry_price", 0.0)
                            is_sh_m = bool(p.get("is_short", False))
                            mtm += ((ep_m - ltp_val) if is_sh_m else (ltp_val - ep_m)) * p.get("quantity", 0)
                        else:
                            ltp_val = last_ltp.get(s, p.last_price)
                            is_sh_m = bool(getattr(p, "is_short", False))
                            mtm += ((p.entry_price - ltp_val) if is_sh_m else (ltp_val - p.entry_price)) * p.remaining_quantity
                    realized = getattr(trader, "realized_pnl_today", 0.0)
                    trades_done = getattr(trader, "trades_today", 0)
                    held_str = ", ".join(open_pos.keys()) if open_pos else "None"
                    _hb_b, _, _hb_tot = get_live_market_breadth()
                    update_min_breadth(now_.time(), _hb_b, _hb_tot)
                    top3_live = get_live_top_gainers(3)
                    top3_str = ", ".join(f"{s}({g:+.1f}%)" for s, g, _ in top3_live) if top3_live else "Warming"
                    coverage = ""
                    if late_session:
                        end = minute_number(t) - 1
                        ready = sum(
                            prev_close_map.get(sym, 0) > 0 and
                            has_entry_history(minutes, end, "TOP GAINER SURGE", late=True)
                            for sym, minutes in seen_minutes.items()
                        )
                        coverage = f" | Late start | TOP history: {ready}/{len(symbols_list)}"
                    print(
                        f"[*] Heartbeat {now_.strftime('%H:%M:%S')} | Quotes: {stats['quotes']:,} "
                        f"| Trades: {trades_done}/{MAX_TRADES_PER_DAY} | Held: {held_str} "
                        f"| Net realized: ₹{trader.realized_net_today:+,.2f} | MTM: ₹{mtm:+,.2f} | Top3: {top3_str}{coverage} | Err: {stats['errors']}",
                        flush=True,
                    )
            except Exception:
                stats["errors"] += 1
                if RECORD_ONLY or PAPER_SESSION:
                    shutdown.set()
                    raise
                if stats["errors"] <= 5:
                    print("\n[-] Housekeeping error:\n" + traceback.format_exc())

    def handle_quote(token_id: str, ltp: float, cum_vol: int):
        nonlocal late_session
        symbol = tok_to_sym.get(token_id)
        if not symbol or not math.isfinite(ltp) or ltp <= 0:
            return
        stats["quotes"] += 1
        now_ = now_ist()
        t = now_.time()

        if RECORD_ONLY:
            if MARKET_OPEN <= t < MARKET_CLOSE:
                append_live_bars(symbol, builder.on_tick(symbol, now_, ltp, cum_vol))
            return
        if PREOPEN_START <= t < MARKET_OPEN:
            preopen_ltp[symbol] = ltp
            if cum_vol > 0:
                preopen_vol[symbol] = cum_vol
            return

        if t < PREOPEN_START or t >= MARKET_CLOSE:
            return

        if late_session is None:
            late_session = minute_number(t) > OPEN_MINUTE or t.second > 15
            if late_session:
                mode_tag = "PAPER" if PAPER_SESSION else "LIVE"
                print(f"[{mode_tag}] Late start enabled. TOP needs 6, VOL 11 and WASH 15 consecutive "
                      "completed minutes, then confirmation. Using observed InvestRight data only.", flush=True)
        last_ltp[symbol] = ltp
        last_seen[symbol] = now_

        if symbol not in open_price_map:
            open_price_map[symbol] = ltp
        if ltp > day_high_map.get(symbol, 0.0):
            day_high_map[symbol] = ltp
        if ltp < day_low_map.get(symbol, 1e9):
            day_low_map[symbol] = ltp
        if t < OR_END_TIME and ltp > or_high_map.get(symbol, 0.0):
            or_high_map[symbol] = ltp
        if t < OR_END_TIME and ltp < or_low_map.get(symbol, 1e9):
            or_low_map[symbol] = ltp

        if symbol in getattr(trader, "open_positions", {}):
            if PAPER_SESSION:
                current_ts = now_.strftime("%Y-%m-%d %H:%M:%S")
                pos = trader.open_positions[symbol]
                held_minutes = int((now_.replace(tzinfo=None, second=0, microsecond=0)
                                    - datetime.fromisoformat(pos.entry_time).replace(second=0, microsecond=0)
                                    ).total_seconds() // 60)
                if t >= dtime(15, 29):
                    trader._exit_position(symbol, ltp, current_ts, "EOD_1529_EXIT")
                elif pos.is_early_gap and held_minutes >= 25 and pos.highest_price < pos.entry_price * 1.015:
                    trader._exit_position(symbol, ltp, current_ts, "GAP_TSTOP(25m)")
                else:
                    trader.update_price(symbol, ltp, current_ts, is_bar_close=False)

            else:
                trader.update_price(symbol, ltp, now_.strftime("%Y-%m-%d %H:%M:%S"), is_bar_close=False)

        if ENABLE_OPENING_GAP and MARKET_OPEN <= t < OPEN_MINUTE_END and symbol not in triggered_today:
            prev_c = prev_close_map.get(symbol, 0.0)
            open_p = open_price_map.get(symbol, ltp)
            if prev_c > 0 and ltp >= open_p and cum_vol > 0:
                gain_pct = ((ltp - prev_c) / prev_c) * 100.0
                turnover = ltp * cum_vol
                if MIN_PREOPEN_GAP_PCT <= gain_pct <= MAX_PREOPEN_GAP_PCT and turnover >= MIN_PREOPEN_TURNOVER_INR:
                    triggered_today.add(symbol)
                    vw = vol_windows.get(symbol)
                    avg_vol = (sum(vw) / len(vw)) if vw else 0.0
                    rvol = (cum_vol / avg_vol) if avg_vol > 0 else 5.0
                    score = gain_pct * math.log10(max(turnover, 10.0))
                    alert = SpikeAlert(
                        symbol=symbol,
                        timestamp=now_.strftime("%Y-%m-%d %H:%M:%S"),
                        current_price=ltp,
                        price_change_pct=gain_pct,
                        current_volume=cum_vol,
                        avg_volume=avg_vol,
                        rvol=rvol,
                        buy_ratio=0.95,
                        direction="OPENING GAP SURGE",
                        is_range_breakout=True,
                    )
                    pending_alerts.append((score, alert))

        if t >= MARKET_CLOSE:
            return
        completed_bars = builder.on_tick(symbol, now_, ltp, cum_vol)
        if completed_bars:
            pending_alerts.extend(collect_alerts(symbol, completed_bars))

    def process_message(raw):
        stats["ticks"] += 1
        try:
            if isinstance(raw, bytes):
                for token_id, ltp, cum_vol in decode_hdfc_binary_ticks(raw):
                    handle_quote(token_id, ltp, cum_vol)
                return

            if not raw or not raw.strip():
                return
            stripped = raw.strip()
            if not (stripped.startswith("{") or stripped.startswith("[")):
                return
            msg = json.loads(stripped)
            if not isinstance(msg, dict):
                return
            if msg.get("type") == "heartbeat" or msg.get("response") == "subscribed":
                return

            raw_id = str(msg.get("token") or msg.get("scripId", "")).replace("NSE_", "")
            ltp = float(msg.get("ltp") or msg.get("last_price") or 0.0)
            cum_vol = int(msg.get("volume") or msg.get("ttv") or 0)
            handle_quote(raw_id, ltp, cum_vol)
        except json.JSONDecodeError:
            pass
        except Exception:
            stats["errors"] += 1
            if stats["errors"] <= 5:
                print("\n[-] Tick processing error:\n" + traceback.format_exc())

    async def run_socket_worker(conn_id: int, conn_tokens: list):
        def disconnected():
            symbols = (tok_to_sym[str(k)] for k in conn_tokens)
            for sym, completed in builder.disconnect(symbols, now_ist()):
                append_live_bars(sym, completed)

        sub_batches = [conn_tokens[i:i + 20] for i in range(0, len(conn_tokens), 20)]
        import random as _ws_random, time as _ws_time
        reconnect_attempt = 0
        conn_ok_at = None
        while not shutdown.is_set():
            if now_ist().time() < WS_CONNECT_START:
                print(f"[*] [Socket {conn_id}] Standby until {WS_CONNECT_START.strftime('%H:%M:%S')} IST...", flush=True)
                while not shutdown.is_set() and now_ist().time() < WS_CONNECT_START:
                    await asyncio.sleep(1.0)
                if shutdown.is_set():
                    break
                await asyncio.sleep((conn_id - 1) * 0.5)
            try:
                stale_reconnect = False
                fresh_token = get_access_token() or token
                cur_ws_url = f"{WS_BASE}?api_key={API_KEY}&token={fresh_token}"
                print(f"[*] [Socket {conn_id}] Connecting ({len(conn_tokens)} stocks)...", flush=True)
                async with websockets.connect(cur_ws_url, **ws_options) as ws:
                    for chunk in sub_batches:
                        sub_items = [{"scripId": f"NSE_{tok_id}", "type": "ALL"} for tok_id in chunk]
                        await ws.send(json.dumps({"heart_beat": False, "subscribe": sub_items}))
                        await asyncio.sleep(0.05)
                    print(f"[+] [Socket {conn_id}] Subscribed {len(conn_tokens)} stocks in {len(sub_batches)} batches.", flush=True)
                    conn_ok_at = _ws_time.monotonic()
                    last_quote_mono = conn_ok_at
                    market_watch_mono = None

                    while not shutdown.is_set():
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=5)
                            q_before = stats["quotes"]
                            process_message(raw)
                            if stats["quotes"] > q_before:
                                last_quote_mono = _ws_time.monotonic()
                                if MARKET_OPEN <= now_ist().time() < MARKET_CLOSE:
                                    reconnect_attempt = 0
                        except asyncio.TimeoutError:
                            pass
                        cur_t = now_ist().time()
                        if MARKET_OPEN <= cur_t < dtime(15, 29, 0):
                            now_m = _ws_time.monotonic()
                            if market_watch_mono is None:
                                market_watch_mono = now_m
                            silent_for = now_m - max(last_quote_mono, market_watch_mono)
                            if silent_for >= WS_ZOMBIE_SILENCE_SEC:
                                print(
                                    f"\n[!] [Socket {conn_id}] No quotes for {silent_for:.0f}s during market hours (zombie feed). Forcing reconnect...",
                                    flush=True,
                                )
                                stale_reconnect = True
                                break
                        else:
                            market_watch_mono = None

                if stale_reconnect and not shutdown.is_set():
                    disconnected()
                    conn_ok_at = None
                    delay = min(15.0, 2.0 * (1.5 ** min(reconnect_attempt, 5))) + (conn_id - 1) * 0.7 + _ws_random.uniform(0.0, 1.0)
                    reconnect_attempt += 1
                    print(f"[*] [Socket {conn_id}] Re-subscribing after zombie feed in {delay:.1f}s...", flush=True)
                    await asyncio.sleep(delay)

            except websockets.exceptions.ConnectionClosed as conn_err:
                disconnected()
                if conn_ok_at is not None and (_ws_time.monotonic() - conn_ok_at) >= 120.0:
                    reconnect_attempt = 0
                conn_ok_at = None
                delay = min(15.0, 2.0 * (1.5 ** min(reconnect_attempt, 5))) + (conn_id - 1) * 0.7 + _ws_random.uniform(0.0, 1.0)
                reconnect_attempt += 1
                print(f"\n[!] [Socket {conn_id}] Disconnected ({conn_err}). Reconnecting in {delay:.1f}s...")
                await asyncio.sleep(delay)
            except Exception as e:
                disconnected()
                if _http_status(e) in (401, 403):
                    print(f"\n[-] [Socket {conn_id}] Handshake rejected (401/403): session token is invalid or expired. "
                          "Run auth.py and restart.")
                    if not RECORD_ONLY and not PAPER_SESSION:
                        break
                    shutdown.set()
                    raise PermissionError("InvestRight rejected the session. Run auth.py first.") from None
                if conn_ok_at is not None and (_ws_time.monotonic() - conn_ok_at) >= 120.0:
                    reconnect_attempt = 0
                conn_ok_at = None
                delay = min(15.0, 3.0 * (1.5 ** min(reconnect_attempt, 5))) + (conn_id - 1) * 0.7 + _ws_random.uniform(0.0, 1.0)
                reconnect_attempt += 1
                print(f"\n[-] [Socket {conn_id}] Stream error: {type(e).__name__}. Reconnecting in {delay:.1f}s...")
                await asyncio.sleep(delay)

    sweeper = asyncio.create_task(housekeeping())
    try:
        await asyncio.gather(*(
            run_socket_worker(i + 1, chunk) for i, chunk in enumerate(socket_chunks)
        ))
        if sweeper.done():
            sweeper.result()
    finally:
        shutdown.set()
        sweeper.cancel()
        if catalyst_engine is not None:
            catalyst_engine.stop_live_polling()
        try:
            persist_completed(now_ist())
        finally:
            if getattr(trader, "open_positions", None):
                if PAPER_SESSION:
                    trader._save_state()
                    print("[!] Paper position still open. Restart the same day to resume. Flag this session as interrupted.")
                else:
                    trader.close_all_positions(current_prices=last_ltp, reason="SESSION_STOPPED")



def check():
    import contextlib
    from io import StringIO
    mapped,reverse = load_token_map()
    if not mapped or len(mapped)!=len(reverse):
        raise SystemExit("Missing or duplicate symbol tokens. Check token_map.json.")
    with tempfile.TemporaryDirectory() as loc, contextlib.redirect_stdout(StringIO()):
        test = make_trader(Path(loc))
        ts = now_ist().strftime("%Y-%m-%d") + " 10:00:00"
        def example(sym):
            return SpikeAlert(sym,ts,100,1000,250,4,4,True,"TOP GAINER SURGE",atr_pct=0.4)
        one = test.evaluate_entry(example("DEMO_A"),100,ts)
        if not one or one.initial_quantity != int(test.slot_amount // one.entry_price):
            raise RuntimeError("First TOP position size check failed")
        if test.evaluate_entry(example("DEMO_B"),100,ts):
            raise RuntimeError("Single-position check failed")
        test.update_price("DEMO_A",98.9,ts,False)
        test=make_trader(Path(loc))
        if test.sl_today!=1 or test.realized_net_today>=0 or test.trades_today!=1:
            raise RuntimeError("Paper restart check failed")
        test.evaluate_entry(example("DEMO_B"),100,ts)
        test.update_price("DEMO_B",98.9,ts,False)
        if test.can_open_new_trade()[0] or test.open_positions:
            raise RuntimeError("Paper loss halt check failed")
    print(f"PASS | {len(mapped)} mapped symbols | first TOP sizing, paper entry, exit, restart and loss halt.")
    print("Offline only. Run auth.py before the session. No feed or credentials checked.")

def main():
    global trader
    if hasattr(sys.stdout,"reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8",errors="replace")
    if sys.argv[1:] == ["--check"]:
        check()
        return
    if sys.argv[1:] not in ([], ["--live"], ["--record-only"], ["--paper"], ["--paper", "--rising"]):
        raise SystemExit("Usage: python -u stream_tracker.py [--check | --live | --paper | --record-only]")
    if RECORD_ONLY:
        try:
            asyncio.run(stream_and_track())
        except KeyboardInterrupt:
            print("Tracker stopped by user.")
        return
    now = now_ist()
    if now.weekday() >= 5 or now.time() >= MARKET_CLOSE:
        raise SystemExit("Start before 15:30 IST on a regular trading day. Use --check for offline tests.")
    session_date = now.date().isoformat()
    if not API_KEY or not get_access_token():
        raise SystemExit("Check your HDFC configuration and run python auth.py.")
    if LIVE_CLI:
        directory = BASE_DIR / "logs" / ("live_" + session_date)
        directory.mkdir(parents=True, exist_ok=True)
        lock_file = directory / "session.lock"
        try:
            lock_fd = os.open(str(lock_file), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.write(lock_fd, str(os.getpid()).encode("ascii"))
            os.close(lock_fd)
        except FileExistsError:
            raise SystemExit("This live session is already running.") from None
        try:
            with _SessionLog(directory, "live"):
                trader = make_tracker()
                print(f"LIVE BROKER | slot ₹{SLOT_AMOUNT:,.2f} | max {MAX_TRADES_PER_DAY}/day", flush=True)
                try:
                    asyncio.run(stream_and_track())
                except KeyboardInterrupt:
                    print("Live session stopped by user.")
                finally:
                    print(f"Live entries {trader.trades_today} | realized net INR {trader.realized_net_today:+,.2f}")
        finally:
            try:
                lock_file.unlink(missing_ok=True)
            except Exception:
                pass
        return
    directory = BASE_DIR / "logs" / ("paper_" + session_date)
    directory.mkdir(parents=True,exist_ok=True)
    lock_file = directory / "session.lock"
    try:
        lock_fd = os.open(str(lock_file), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        os.write(lock_fd, str(os.getpid()).encode("ascii"))
        os.close(lock_fd)
    except FileExistsError:
        raise SystemExit("This paper session is already running.") from None
    try:
        with _SessionLog(directory, "paper"):
            mode_path = directory / "paper_mode.txt"
            mode = "rising-confirmed-profit"
            previous_mode = mode_path.read_text(encoding="utf-8").strip() if mode_path.exists() else "baseline"
            if (directory / "state.json").exists() and previous_mode != mode:
                print(f"[!] Restoring earlier {previous_mode} state and limits. Mark today as a mixed session.")
                mode = "mixed"
            mode_path.write_text(mode, encoding="utf-8")
            trader = make_trader(directory)
            print(f"PAPER ONLY | {mode} | journal {trader.log_file} | no real orders",flush=True)
            try:
                asyncio.run(stream_and_track())
            except KeyboardInterrupt:
                print("Paper session stopped by user.")
            finally:
                print(f"Paper entries {trader.trades_today} | realized net INR {trader.realized_net_today:+,.2f}")
    finally:
        try:
            lock_file.unlink(missing_ok=True)
        except Exception:
            pass


class _TeeStream:
    """Mirror stdout/stderr writes to session.log without risking live execution."""

    def __init__(self, stream, log_file):
        self._stream = stream
        self._log_file = log_file

    def write(self, data):
        ret = self._stream.write(data) if self._stream is not None else len(data)
        if data:
            try:
                self._log_file.write(data.replace("\r\n", "\n").replace("\r", "\n"))
                if "\n" in data or "\r" in data:
                    self._log_file.flush()
            except Exception:
                pass
        return ret

    def flush(self):
        if self._stream is not None:
            try:
                self._stream.flush()
            except Exception:
                pass
        try:
            self._log_file.flush()
        except Exception:
            pass

    def isatty(self):
        return bool(self._stream.isatty()) if self._stream is not None else False

    def __getattr__(self, name):
        return getattr(self._stream, name)


class _SessionLog:
    """Attach a per-session UTF-8 tee log strictly after acquiring session.lock."""

    def __init__(self, directory, label):
        self.path = directory / "session.log"
        self.label = label
        self._fh = None
        self._orig_stdout = None
        self._orig_stderr = None

    def __enter__(self):
        self._orig_stdout = sys.stdout
        self._orig_stderr = sys.stderr
        try:
            self._fh = self.path.open("a", encoding="utf-8", errors="replace", buffering=1)
            self._fh.write(
                f"\n=== SESSION START ({self.label}) {now_ist().strftime('%Y-%m-%d %H:%M:%S IST')} "
                f"| PID {os.getpid()} ===\n"
            )
            self._fh.flush()
            sys.stdout = _TeeStream(self._orig_stdout, self._fh)
            sys.stderr = _TeeStream(self._orig_stderr, self._fh)
        except Exception as exc:
            if self._fh is not None:
                try:
                    self._fh.close()
                except Exception:
                    pass
                self._fh = None
            sys.stdout = self._orig_stdout
            sys.stderr = self._orig_stderr
            print(f"[!] Could not open session log {self.path}: {exc}", flush=True)
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        fh = self._fh
        self._fh = None
        sys.stdout = self._orig_stdout
        sys.stderr = self._orig_stderr
        if fh is not None:
            try:
                if exc_type is not None and exc_type is not KeyboardInterrupt:
                    fh.write(f"\n[!] EXIT EXCEPTION: {exc_type.__name__}: {exc_val}\n")
                fh.write(
                    f"=== SESSION END ({self.label}) {now_ist().strftime('%Y-%m-%d %H:%M:%S IST')} ===\n"
                )
                fh.flush()
            except Exception:
                pass
            finally:
                try:
                    fh.close()
                except Exception:
                    pass
        return False


if __name__ == "__main__":
    main()
