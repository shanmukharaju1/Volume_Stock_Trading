import json
import warnings
import math
import sys
import time
from collections import defaultdict, deque
from datetime import time as dtime

from config import BASE_DIR
from engine import SpikeAlert, breakout_scale
from paper_trader import first_top_budget, stalled_breakout_floor, simulated_fees, recovery_allows_entry, profit_allows_entry
from rising_leaders import rising_signal
from historical_loader import report_coverage, load_hdfc_backtest_data
from catalyst_engine import CatalystEngine, StairTracker, STAIR_MIN_BREADTH_PCT

# ==============================================================================
#  COMBO A STRATEGY PARAMETERS (SYNCED WITH STREAM_TRACKER / BROKER / PAPER)
# ==============================================================================
ENTRY_START = dtime(9, 45)
ENTRY_CUTOFF = dtime(12, 30)
OR_END_TIME = dtime(9, 30)

MAX_SLOTS = 1
BASE_CAPITAL = 100000.0
COMPOUND_EQUITY = False
DEPLOYABLE_CAPITAL_PCT = 0.995
EXTRA_SLIPPAGE_BPS = 10.0  # extra bps per side on top of base simulated_fees (~15 bps total)
DAILY_LOSS_PCT = 3.5            # 3.5% dynamic daily loss halt (mode=ALL_HTF_3.5)
UNTHROTTLED_SLOT = True
RECYCLE_INTRADAY_PROFIT = False
SLOT_AMOUNT = BASE_CAPITAL * DEPLOYABLE_CAPITAL_PCT
MAX_TRADES_PER_DAY = 4
MAX_DAILY_LOSS_INR = BASE_CAPITAL * (DAILY_LOSS_PCT / 100.0)
MIN_REMAINING_LOSS_INR = MAX_DAILY_LOSS_INR * 0.30
DAILY_PROFIT_LOCK_INR = 0.0
GIVEBACK_GUARD_PCT = 2.0        # Halt after SL if prior realized daily net >= +2.0%
WEAK_BREADTH_EXC_ENABLED = True
WEAK_BREADTH_EXC_MIN_CUSHION_PCT = 1.5   # Require >= +1.5% (+₹1,500) realized net before [EXC]
WEAK_BREADTH_EXC_MIN_BREADTH = 0.35      # Allow [EXC] when breadth is 35%..49.9%
WEAK_BREADTH_EXC_SLOT_MULT = 1.0         # Full ₹99,500 slot (B1/N3)
PER_TRADE_TP_PCT = 7.5
END_DATE = None

# Sleeves: 09:16 Opening Gap (<= +9.0% DayGain) + 09:42-12:30 Staircase
ENABLE_OPENING_GAP = False
ENABLE_GAP_0916 = False
GAP_0916_MAX_DAY_GAIN_PCT = 9.0

MIN_MARKET_BREADTH_PCT = 0.50
EOD_EXIT_TIME = dtime(15, 29)  # Final 1m bar before NSE 15:30 IST regular market close
MAX_SL_PER_DAY = 2  # Circuit breaker: halt session after 2 full stop-loss exits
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
HTF_SL_PCT = 1.50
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

# Staircase Trend & Liquidity Filters
MIN_OPENING_GAP_PCT = -99.0
MIN_DAY_GAIN_PCT = 2.5
MIN_INTRADAY_GAIN_PCT = 0.0
MAX_DAY_GAIN_PCT = 5.25
TREND_WINDOW = 10
MIN_15M_CLIMB_PCT = 0.60
MAX_15M_CLIMB_PCT = 2.50
MIN_SMOOTHNESS = 0.35
MIN_15M_AVG_RVOL = 1.35
MAX_15M_AVG_RVOL = 99.0
MIN_15M_TURNOVER_INR = 5000000.0
MAX_DIST_FROM_HIGH_PCT = 0.40
MAX_VWAP_EXT_PCT = 99.0
MAX_ENTRY_PRICE = 15000.0
MIN_SCORE = 165.0

# ATR14 Stops, Breakeven Lock, Progressive Trail & 5m HTF Filter
STOP_LOSS_PCT = 1.5
BREAKEVEN_ACTIVATE_PCT = 0.0  # BE OFF (paired with <=₹50Cr cap: +₹10,166 / -42% DD plateau)
TRAIL_ACTIVATE_PCT = 4.0
TRAIL_DROP_PCT = 2.0
PROGRESSIVE_TRAIL_ACTIVATE_PCT = 6.0
PROGRESSIVE_TRAIL_DROP_PCT = 1.2
TIME_STOP_MINUTES = 0
TIME_STOP_MIN_PEAK_PCT = 0.5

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
DECAY_ROI_1_PEAK_PCT = 1.5
DECAY_ROI_1_LOCK_PCT = 0.8
DECAY_ROI_1_PEAK_FRAC = 0.75    # Peak-scaled 60m lock: max(1.2%, 55% of peak gain) when peak >= +2.5%
VOL_TOP5_BYPASS_MIN_BREADTH = 0.25  # Allow Top-5 NSE Gainer [VOL] breakouts when breadth >= 25%
ENABLE_P8_CATALYST = True
ENABLE_STAIR_SLEEVE = False
ENABLE_STANDALONE_TOP_SLEEVE = False
from exhaustion_filter import get_cached_exhaustion_map
ENABLE_BREADTH_SECTOR_SIZING = False
ENABLE_EXHAUSTION_FILTER = True
MAX_PRIOR_DAY_OC_PCT = 4.0
MAX_PRIOR_2SESS_CC_PCT = 6.0
MAX_MOM_TURNOVER_CR = 50.0          # Cap TOP/VOL cumulative turnover (INR Cr) through confirm bar
ENFORCE_MOM_TURNOVER_CAP = True     # True = enforce <= MAX_MOM_TURNOVER_CR (₹50Cr cap + BE OFF plateau)
BREADTH_SLOPE15_HALF_THRESHOLD = -0.02
BREADTH_SECTOR_SLOT_MULT = 0.5
DECAY_ROI_2_BARS = 0
DECAY_ROI_2_PEAK_PCT = 1.2
DECAY_ROI_2_LOCK_PCT = 0.5

USE_HTF5_FILTER = True
HTF5_EMA_PERIOD = 8
CONFIRM_1BAR = True
DOA_STALL_MINUTES = 0
DOA_STALL_MIN_PEAK_PCT = 0.25
TIER1_BE_ACTIVATE_PCT = 0.0
TIER1_BE_LOCK_PCT = 0.15

# Verified HDFC Contract-Note All-In Round-Trip Cost Rate (0.1542% of single-side turnover)
TOKEN_MAP_FILE = BASE_DIR / "token_map.json"


def parse_bar_time(ts_str: str):
    try:
        t_part = str(ts_str).strip().split(" ")[1]
        hh, mm, ss = map(int, t_part.split(":")[:3])
        return dtime(hh, mm, ss)
    except Exception:
        return None


def compute_nse_prev_close(prior_bars: list) -> float:
    """Computes NSE-aligned official prev_close via prior session's 15:00-15:30 VWAP (fallback: last bar close)."""
    if not prior_bars:
        return 0.0
    last_ts = str(prior_bars[-1].get("timestamp", ""))
    prev_date = last_ts.split(" ")[0] if " " in last_ts else ""
    last_close = float(prior_bars[-1].get("close", 0.0))
    if not prev_date:
        return last_close

    pv_sum = 0.0
    vol_sum = 0
    for b in prior_bars[-40:]:
        ts = str(b.get("timestamp", ""))
        if not ts.startswith(prev_date):
            continue
        t_obj = parse_bar_time(ts)
        if t_obj and dtime(15, 0) <= t_obj <= dtime(15, 30):
            h = float(b.get("high", b["close"]))
            l = float(b.get("low", b["close"]))
            c = float(b["close"])
            v = int(b.get("volume", 0))
            if c > 0 and v > 0:
                pv_sum += ((h + l + c) / 3.0) * v
                vol_sum += v
    return round(pv_sum / vol_sum, 2) if vol_sum > 0 else last_close


_BT_CATALYST_ENGINE = None


def _get_bt_catalyst_engine(universe_syms) -> CatalystEngine:
    global _BT_CATALYST_ENGINE
    if _BT_CATALYST_ENGINE is None:
        _BT_CATALYST_ENGINE = CatalystEngine(set(universe_syms))
        _BT_CATALYST_ENGINE.load_backtest_cache()
    return _BT_CATALYST_ENGINE


def compute_eod_gainers(source_data: dict, target_date: str, top_n: int = 20) -> list[dict]:
    """Computes end-of-day % gainers from prior close across cached symbols for target_date."""
    rows = []
    for sym, bars in (source_data or {}).items():
        if not isinstance(bars, list) or not bars:
            continue
        p_bars = [b for b in bars if str(b.get("timestamp", "")) < target_date][-200:]
        s_bars = [b for b in bars if str(b.get("timestamp", "")).startswith(target_date)]
        if not p_bars or not s_bars:
            continue
        prev_c = float(p_bars[-1].get("nse_prev_close") or compute_nse_prev_close(p_bars))
        last_b = s_bars[-1]
        last_c = float(last_b.get("close", 0.0))
        if prev_c <= 0 or last_c <= 0:
            continue
        gain_pct = ((last_c - prev_c) / prev_c) * 100.0
        cum_turn = sum(float(b.get("close", 0.0)) * int(b.get("volume", 0) or 0) for b in s_bars)
        rows.append({
            "symbol": sym,
            "prev_close": prev_c,
            "last_close": last_c,
            "gain_pct": gain_pct,
            "turnover_cr": cum_turn / 1e7,
            "bars": len(s_bars),
        })
    rows.sort(key=lambda r: r["gain_pct"], reverse=True)
    return rows[:top_n]


def run_ranked_backtest(historical_data: dict, target_date: str, verbose: bool = True, symbol_filter: str | None = None, day_equity: float = BASE_CAPITAL, *, replay=None, eod_source_data: dict | None = None):
    t0 = time.time()
    profit_guard = replay is None or replay.rule == "profit"
    profit_skips = 0
    recovery = profit_guard or replay.rule == "recovery"
    current_strategy = recovery or replay.rule in ("confirmed", "retention")
    recovery_skips = 0
    active_eq = float(day_equity) if COMPOUND_EQUITY else BASE_CAPITAL
    slot_cap = round(active_eq * DEPLOYABLE_CAPITAL_PCT, 2)
    day_loss_cap = round(active_eq * (DAILY_LOSS_PCT / 100.0), 2)
    min_rem_loss = day_loss_cap * 0.30
    giveback_guard_inr = round(active_eq * (GIVEBACK_GUARD_PCT / 100.0), 2)
    exc_cushion_inr = round(active_eq * (WEAK_BREADTH_EXC_MIN_CUSHION_PCT / 100.0), 2)
    alerts_by_minute = defaultdict(list)
    wash_tracker = {}
    short_orl_tracker = {}
    top_gainer_tracker = {}
    top_sig_ts_by_sym_ts = {}
    leaderboard_snaps = defaultdict(list)
    htf_tracker = {}
    htf_sig_ts_by_sym_ts = {}
    htf_lb_snaps = defaultdict(list)
    top_loser_tracker = {}
    top_l_sig_ts_by_sym_ts = {}
    loser_snaps = defaultdict(list)
    vrev_tracker = {}
    atr_by_sym_ts_dir = {}
    all_day_alerts = []
    session_bars_by_sym = {}
    atr_by_sym_ts = {}
    breadth_tot = defaultdict(int)
    breadth_grn = defaultdict(int)
    cat_engine = _get_bt_catalyst_engine(historical_data.keys()) if (ENABLE_P8_CATALYST or ENABLE_STAIR_SLEEVE or ENABLE_BREADTH_SECTOR_SIZING) else None
    stair_tracker = StairTracker() if replay is None and ENABLE_STAIR_SLEEVE else None
    raw_stair_by_ts = defaultdict(list)
    gain_by_ts = defaultdict(dict)

    for sym, bars in historical_data.items():
        prior_bars = [b for b in bars if str(b.get("timestamp", "")) < target_date][-200:]
        session_bars = [b for b in bars if str(b.get("timestamp", "")).startswith(target_date)]
        session_bars = [b for b in session_bars if (parse_bar_time(str(b.get("timestamp", ""))) or dtime(15, 30)) <= EOD_EXIT_TIME] or session_bars
        if not prior_bars or not session_bars:
            continue

        session_bars_by_sym[sym] = session_bars
        prev_close = float(prior_bars[-1].get("nse_prev_close") or compute_nse_prev_close(prior_bars))
        if prev_close <= 0:
            continue

        vol_window = deque((int(b.get("volume", 0)) for b in prior_bars[-20:]), maxlen=20)
        tr_win = deque(maxlen=ATR_PERIOD)
        for pb_i in range(max(1, len(prior_bars) - ATR_PERIOD), len(prior_bars)):
            ph, pl, ppc = float(prior_bars[pb_i]["high"]), float(prior_bars[pb_i]["low"]), float(prior_bars[pb_i - 1]["close"])
            tr_win.append(max(ph - pl, abs(ph - ppc), abs(pl - ppc)))
        prev_bar_c = float(prior_bars[-1]["close"])
        htf_bucket = None
        htf_open = htf_close = 0.0
        htf_ema = None
        k_htf = 2.0 / (HTF5_EMA_PERIOD + 1.0)
        turn_win = deque(maxlen=TREND_WINDOW + 1)
        open_win = deque(maxlen=TREND_WINDOW + 1)
        close_hist = deque(maxlen=TREND_WINDOW + 1)
        rvol_hist = deque(maxlen=TREND_WINDOW)
        turn_hist = deque(maxlen=TREND_WINDOW)

        session_open = float(session_bars[0]["open"])
        or_high = 0.0
        or_low = 1e9
        running_high = 0.0
        running_low = 1e9
        cum_pv = 0.0
        cum_vol = 0
        cum_turn = 0.0
        ema5 = None
        ema15 = None
        k5 = 2.0 / (5.0 + 1.0)
        k15 = 2.0 / (15.0 + 1.0)
        triggered = False

        for bar_idx, bar in enumerate(session_bars):
            ts = str(bar.get("timestamp", ""))
            t_obj = parse_bar_time(ts)
            close_p = float(bar["close"])
            open_p = float(bar["open"])
            high_p = float(bar.get("high", close_p))
            low_p = float(bar.get("low", close_p))
            vol = int(bar.get("volume", 0))
            if close_p <= 0 or open_p <= 0 or not t_obj:
                continue
            breadth_tot[ts] += 1
            if close_p > prev_close:
                breadth_grn[ts] += 1

            tr = max(high_p - low_p, abs(high_p - prev_bar_c), abs(low_p - prev_bar_c))
            tr_win.append(tr)
            prev_bar_c = close_p
            atr_pct = ((sum(tr_win) / len(tr_win)) / close_p * 100.0) if tr_win else 1.0

            b_min = (t_obj.hour * 60 + t_obj.minute) // 5
            if htf_bucket != b_min:
                if htf_bucket is not None:
                    htf_ema = htf_close if htf_ema is None else (htf_close * k_htf + htf_ema * (1.0 - k_htf))
                htf_bucket = b_min
                htf_open = open_p
            htf_close = close_p
            cur_htf_ema = htf_close if htf_ema is None else (htf_close * k_htf + htf_ema * (1.0 - k_htf))
            htf5_bull = (close_p > cur_htf_ema) and (htf_close > htf_open)
            htf5_bear = (close_p < cur_htf_ema) and (htf_close < htf_open)

            if high_p > running_high:
                running_high = high_p
            if low_p < running_low:
                running_low = low_p
            if t_obj < OR_END_TIME and high_p > or_high:
                or_high = high_p
            if t_obj < OR_END_TIME and low_p < or_low:
                or_low = low_p

            typical_p = (high_p + low_p + close_p) / 3.0
            cum_pv += typical_p * vol
            cum_vol += vol
            cum_turn += close_p * vol
            dg_lb = ((close_p - prev_close) / prev_close) * 100.0
            gain_by_ts[ts][sym] = dg_lb
            if stair_tracker is not None:
                _st_cand = stair_tracker.update_1m_bar(sym, ts, open_p, high_p, low_p, close_p, vol, prev_close)
                if _st_cand is not None:
                    raw_stair_by_ts[ts].append(_st_cand)
            if cum_turn >= 10000000.0 and dg_lb > 0:
                leaderboard_snaps[ts].append((dg_lb, sym))
            if cum_turn >= HTF_RANK_MIN_TURN_INR and dg_lb > 0:
                htf_lb_snaps[ts].append((dg_lb, sym))
            elif cum_turn >= 10000000.0 and dg_lb < 0:
                loser_snaps[ts].append((dg_lb, sym))
            vwap = (cum_pv / cum_vol) if cum_vol > 0 else close_p

            ema5 = close_p if ema5 is None else (close_p * k5 + ema5 * (1.0 - k5))
            ema15 = close_p if ema15 is None else (close_p * k15 + ema15 * (1.0 - k15))

            avg_vol = (sum(vol_window) / len(vol_window)) if vol_window else 0.0
            rvol = (vol / avg_vol) if avg_vol > 0 else 0.0
            vol_window.append(vol)

            turn_win.append(close_p * vol)
            open_win.append(open_p)
            close_hist.append(close_p)
            rvol_hist.append(rvol)
            turn_hist.append(close_p * vol)

            if ENABLE_GAP_0916 and not triggered and dtime(9, 15) <= t_obj < dtime(9, 16) and len(close_hist) == 1:
                gp = ((open_p - prev_close) / prev_close) * 100.0
                dg_gap = ((close_p - prev_close) / prev_close) * 100.0
                ot = open_p * vol
                if 2.5 <= gp <= 12.0 and dg_gap <= GAP_0916_MAX_DAY_GAIN_PCT and ot >= 10000000.0 and close_p >= open_p and close_p <= MAX_ENTRY_PRICE and bar_idx + 1 < len(session_bars):
                    triggered = True
                    nxt_bar = session_bars[bar_idx + 1]
                    e_ts = ts if replay is not None else str(nxt_bar.get("timestamp", ts))
                    sc = max(rvol, 2.0) * max(((close_p - prev_close) / prev_close) * 100.0, 0.1)
                    synthetic_gap = SpikeAlert(
                        symbol=sym,
                        timestamp=e_ts,
                        current_price=close_p,
                        price_change_pct=((close_p - prev_close) / prev_close) * 100.0,
                        current_volume=vol,
                        avg_volume=avg_vol,
                        rvol=max(rvol, 2.0),
                        buy_ratio=1.0,
                        direction="OPENING GAP SURGE",
                        is_range_breakout=True,
                    )
                    atr_by_sym_ts[(sym, e_ts)] = -0.75
                    alerts_by_minute[e_ts].append((sc, synthetic_gap))
                    all_day_alerts.append((sc, synthetic_gap))
                    continue

            ws_w = wash_tracker.setdefault((sym, target_date), {"run_l": 1e9, "lh": deque(maxlen=15), "prev_c": prev_close, "prev_vwap": prev_close, "fired": False})
            if low_p < ws_w["run_l"]:
                ws_w["run_l"] = low_p
            ws_w["lh"].append(low_p)
            if (
                ENABLE_PM_WASH_REV
                and not triggered
                and not ws_w["fired"]
                and WASH_START <= t_obj <= WASH_CUTOFF
                and len(ws_w["lh"]) == 15
            ):
                min_dg_w = ((ws_w["run_l"] - prev_close) / prev_close) * 100.0
                dg_w = ((close_p - prev_close) / prev_close) * 100.0
                recent_low14 = min(list(ws_w["lh"])[:-1])
                sum_15m_turn_w = sum(turn_hist)
                if (
                    -7.0 <= min_dg_w <= -3.0
                    and -5.5 <= dg_w <= -0.3
                    and recent_low14 > ws_w["run_l"] * 1.002
                    and ws_w["prev_c"] <= ws_w["prev_vwap"]
                    and close_p > vwap
                    and close_p > ema5
                    and close_p > open_p
                    and rvol >= 2.0
                    and sum_15m_turn_w >= 5e6
                    and close_p <= MAX_ENTRY_PRICE
                    and bar_idx + 1 < len(session_bars)
                ):
                    nxt_bar = session_bars[bar_idx + 1]
                    nxt_px = float(nxt_bar["close"])
                    if close_p <= nxt_px <= MAX_ENTRY_PRICE:
                        ws_w["fired"] = True
                        triggered = True
                        e_ts = str(nxt_bar.get("timestamp", ts))
                        e_vol = int(nxt_bar.get("volume", vol))
                        sc_w = abs(min_dg_w) * math.log10(max(sum_15m_turn_w / 1e6, 1.5)) * (rvol ** 0.5) * 16.0
                        wash_sl = min(max(1.3 * atr_pct, 0.85), 1.5)
                        synthetic_wash = SpikeAlert(
                            symbol=sym,
                            timestamp=e_ts,
                            current_price=nxt_px,
                            price_change_pct=((nxt_px - prev_close) / prev_close) * 100.0,
                            current_volume=e_vol,
                            avg_volume=avg_vol,
                            rvol=rvol,
                            buy_ratio=1.0,
                            direction="PM WASHOUT RECLAIM",
                            is_range_breakout=False,
                        )
                        atr_by_sym_ts[(sym, e_ts)] = -(100.0 + wash_sl)
                        alerts_by_minute[e_ts].append((sc_w, synthetic_wash))
                        all_day_alerts.append((sc_w, synthetic_wash))
            ws_w["prev_c"] = close_p
            ws_w["prev_vwap"] = vwap

            if (
                ENABLE_SHORT_ORL
                and not triggered
                and not short_orl_tracker.get((sym, target_date), False)
                and SHORT_ORL_START <= t_obj <= SHORT_ORL_CUTOFF
                and or_low < 1e8
                and len(close_hist) >= 10
            ):
                dg_s = ((close_p - prev_close) / prev_close) * 100.0
                dist_low_s = ((close_p - running_low) / running_low * 100.0) if running_low > 0 else 0.0
                sum_15m_turn_s = sum(turn_hist)
                if (
                    -4.5 <= dg_s <= -1.5
                    and close_p < or_low
                    and close_p < vwap
                    and close_p < ema5 < ema15
                    and close_p < open_p
                    and close_p < session_open
                    and dist_low_s <= 0.35
                    and rvol >= 2.0
                    and sum_15m_turn_s >= 10000000.0
                    and htf5_bear
                    and close_p <= MAX_ENTRY_PRICE
                    and bar_idx + 1 < len(session_bars)
                ):
                    nxt_bar = session_bars[bar_idx + 1]
                    nxt_px = float(nxt_bar["close"])
                    if 0 < nxt_px <= close_p and nxt_px <= MAX_ENTRY_PRICE:
                        short_orl_tracker[(sym, target_date)] = True
                        triggered = True
                        e_ts = str(nxt_bar.get("timestamp", ts))
                        e_vol = int(nxt_bar.get("volume", vol))
                        sc_s = abs(dg_s) * math.log10(max(sum_15m_turn_s / 1e6, 1.5)) * (rvol ** 0.5) * 20.0
                        orl_sl = min(max(1.2 * atr_pct, 0.85), 1.25)
                        synthetic_short = SpikeAlert(
                            symbol=sym,
                            timestamp=e_ts,
                            current_price=nxt_px,
                            price_change_pct=((nxt_px - prev_close) / prev_close) * 100.0,
                            current_volume=e_vol,
                            avg_volume=avg_vol,
                            rvol=rvol,
                            buy_ratio=1.0,
                            direction="ORL BREAKDOWN SHORT",
                            is_range_breakout=False,
                        )
                        atr_by_sym_ts[(sym, e_ts)] = -(200.0 + orl_sl)
                        alerts_by_minute[e_ts].append((sc_s, synthetic_short))
                        all_day_alerts.append((sc_s, synthetic_short))

            if (
                ENABLE_TOP_LOSER
                and TOP_LOSER_START <= t_obj <= TOP_LOSER_CUTOFF
                and len(close_hist) >= 6
            ):
                open_gap_tl = ((session_open - prev_close) / prev_close) * 100.0
                intra_g_tl = ((close_p - session_open) / session_open) * 100.0 if session_open > 0 else 0.0
                dl_tl = ((close_p - running_low) / running_low * 100.0) if running_low > 0 else 0.0
                if (
                    open_gap_tl >= -6.5
                    and intra_g_tl <= -TOP_LOSER_MIN_INTRA_DROP_PCT
                    and -10.0 <= dg_lb <= -3.0
                    and close_p < open_p
                    and close_p < session_open
                    and (or_low < 1e8 and close_p < or_low)
                    and (close_p < ema5 < ema15 < vwap)
                    and dl_tl <= 0.25
                    and rvol >= 2.0
                    and cum_turn >= TOP_LOSER_MIN_TURNOVER_INR
                    and htf5_bear
                    and close_p <= MAX_ENTRY_PRICE
                    and bar_idx + 1 < len(session_bars)
                ):
                    nxt_bar = session_bars[bar_idx + 1]
                    nxt_px = float(nxt_bar["close"])
                    if 0 < nxt_px <= close_p and nxt_px <= MAX_ENTRY_PRICE:
                        e_ts = str(nxt_bar.get("timestamp", ts))
                        e_vol = int(nxt_bar.get("volume", vol))
                        sc_tl = abs(intra_g_tl) * math.log10(max(cum_turn / 1e6, 1.5)) * (rvol ** 0.4) * 20.0
                        tl_sl = min(max(1.2 * atr_pct, 0.85), 1.25)
                        synthetic_tl = SpikeAlert(
                            symbol=sym,
                            timestamp=e_ts,
                            current_price=nxt_px,
                            price_change_pct=((nxt_px - prev_close) / prev_close) * 100.0,
                            current_volume=e_vol,
                            avg_volume=avg_vol,
                            rvol=rvol,
                            buy_ratio=1.0,
                            direction="TOP LOSER SHORT",
                            is_range_breakout=False,
                        )
                        atr_by_sym_ts_dir[(sym, e_ts, "TOP LOSER SHORT")] = -(200.0 + tl_sl)
                        top_l_sig_ts_by_sym_ts[(sym, e_ts)] = ts
                        alerts_by_minute[e_ts].append((sc_tl, synthetic_tl))
                        all_day_alerts.append((sc_tl, synthetic_tl))

            if (
                ENABLE_VREV_THRUST
                and not vrev_tracker.get((sym, target_date), False)
                and VREV_START <= t_obj <= VREV_CUTOFF
                and len(close_hist) >= 10
            ):
                min_dg_v = ((running_low - prev_close) / prev_close) * 100.0
                dh_v = ((running_high - close_p) / running_high * 100.0) if running_high > 0 else 0.0
                if (
                    (min_dg_v <= -2.0 or dg_lb >= 1.5)
                    and -1.0 <= dg_lb <= 6.0
                    and close_p > vwap
                    and (close_p > ema5 > ema15)
                    and close_p > open_p
                    and close_p > session_open
                    and dh_v <= 0.30
                    and rvol >= 2.0
                    and cum_turn >= 15000000.0
                    and (not USE_HTF5_FILTER or htf5_bull)
                    and close_p <= MAX_ENTRY_PRICE
                    and bar_idx + 1 < len(session_bars)
                ):
                    nxt_bar = session_bars[bar_idx + 1]
                    nxt_px = float(nxt_bar["close"])
                    if close_p <= nxt_px <= MAX_ENTRY_PRICE:
                        vrev_tracker[(sym, target_date)] = True
                        e_ts = str(nxt_bar.get("timestamp", ts))
                        e_vol = int(nxt_bar.get("volume", vol))
                        sc_vt = (abs(min_dg_v) + max(dg_lb, 0.5)) * math.log10(max(cum_turn / 1e6, 1.5)) * (rvol ** 0.4) * 15.0
                        vrev_sl = min(max(1.3 * atr_pct, 0.85), 1.5)
                        synthetic_vr = SpikeAlert(
                            symbol=sym,
                            timestamp=e_ts,
                            current_price=nxt_px,
                            price_change_pct=((nxt_px - prev_close) / prev_close) * 100.0,
                            current_volume=e_vol,
                            avg_volume=avg_vol,
                            rvol=rvol,
                            buy_ratio=1.0,
                            direction="VREV THRUST LONG",
                            is_range_breakout=False,
                        )
                        atr_by_sym_ts_dir[(sym, e_ts, "VREV THRUST LONG")] = -(100.0 + vrev_sl)
                        alerts_by_minute[e_ts].append((sc_vt, synthetic_vr))
                        all_day_alerts.append((sc_vt, synthetic_vr))

            if (
                ENABLE_TOP_GAINER
                and TOP_GAINER_START <= t_obj <= TOP_GAINER_CUTOFF
                and len(close_hist) >= 6
            ):
                open_gap_t = ((session_open - prev_close) / prev_close) * 100.0
                intra_g_t = ((close_p - session_open) / session_open) * 100.0 if session_open > 0 else 0.0
                dh_t = ((running_high - close_p) / running_high * 100.0) if running_high > 0 else 0.0
                if (
                    open_gap_t <= 6.5
                    and intra_g_t >= TOP_GAINER_MIN_INTRA_GAIN_PCT
                    and 3.0 <= dg_lb <= 10.0
                    and close_p > open_p
                    and close_p > session_open
                    and (or_high <= 0 or close_p > or_high)
                    and (close_p > ema5 > ema15 > vwap)
                    and dh_t <= 0.25
                    and rvol >= 2.0
                    and cum_turn >= TOP_GAINER_MIN_TURNOVER_INR
                    and (not USE_HTF5_FILTER or htf5_bull)
                    and close_p <= MAX_ENTRY_PRICE
                    and bar_idx + 1 < len(session_bars)
                ):
                    nxt_bar = session_bars[bar_idx + 1]
                    nxt_px = float(nxt_bar["close"])
                    if close_p <= nxt_px <= MAX_ENTRY_PRICE:
                        e_ts = str(nxt_bar.get("timestamp", ts))
                        e_vol = int(nxt_bar.get("volume", vol))
                        sc_t = intra_g_t * math.log10(max(cum_turn / 1e6, 1.5)) * (rvol ** 0.4) * 20.0
                        synthetic_top = SpikeAlert(
                            symbol=sym,
                            timestamp=e_ts,
                            current_price=nxt_px,
                            price_change_pct=((nxt_px - prev_close) / prev_close) * 100.0,
                            current_volume=e_vol,
                            avg_volume=avg_vol,
                            rvol=rvol,
                            buy_ratio=1.0,
                            direction="TOP GAINER SURGE",
                            is_range_breakout=True,
                        )
                        if current_strategy:
                            synthetic_top.confirmation_scale = breakout_scale(ts, close_p, atr_pct, nxt_bar)
                        synthetic_top.confirm_turnover_inr = cum_turn + nxt_px * int(nxt_bar.get("volume", 0) or 0)
                        atr_by_sym_ts[(sym, e_ts)] = atr_pct
                        top_sig_ts_by_sym_ts[(sym, e_ts)] = ts
                        alerts_by_minute[e_ts].append((sc_t, synthetic_top))
                        all_day_alerts.append((sc_t, synthetic_top))

            if ENABLE_HTF_SLEEVE:
                hs_h = htf_tracker.setdefault((sym, target_date), {"imp_min": None, "imp_hi": 0.0, "dead": False})
                if not hs_h["dead"]:
                    cur_min_h = t_obj.hour * 60 + t_obj.minute
                    if hs_h["imp_min"] is None:
                        if t_obj <= HTF_CUTOFF and dg_lb >= HTF_MIN_IMPULSE_PCT and cum_turn >= HTF_MIN_IMPULSE_TURN_INR:
                            hs_h["imp_min"] = cur_min_h
                            hs_h["imp_hi"] = running_high
                    else:
                        el_h = cur_min_h - hs_h["imp_min"]
                        if t_obj > HTF_CUTOFF or el_h >= HTF_MAX_BASE_BARS:
                            hs_h["dead"] = True
                        elif close_p < vwap * HTF_VWAP_TOL or (hs_h["imp_hi"] > 0 and (hs_h["imp_hi"] - low_p) / hs_h["imp_hi"] * 100.0 > HTF_MAX_PULLBACK_PCT):
                            hs_h["dead"] = True
                        elif el_h >= HTF_MIN_BASE_BARS and close_p > hs_h["imp_hi"] and close_p > open_p:
                            hs_h["dead"] = True
                            if (
                                HTF_MIN_DAY_GAIN_PCT <= dg_lb <= HTF_MAX_DAY_GAIN_PCT
                                and cum_turn >= HTF_MIN_BRK_TURN_INR
                                and close_p <= MAX_ENTRY_PRICE
                                and bar_idx + 1 < len(session_bars)
                            ):
                                nxt_bar = session_bars[bar_idx + 1]
                                nxt_px = float(nxt_bar["close"])
                                nxt_vol = int(nxt_bar.get("volume", 0) or 0)
                                if nxt_vol > 0 and close_p <= nxt_px <= MAX_ENTRY_PRICE:
                                    e_ts = str(nxt_bar.get("timestamp", ts))
                                    synthetic_htf = SpikeAlert(
                                        symbol=sym,
                                        timestamp=e_ts,
                                        current_price=nxt_px,
                                        price_change_pct=((nxt_px - prev_close) / prev_close) * 100.0,
                                        current_volume=nxt_vol,
                                        avg_volume=avg_vol,
                                        rvol=rvol,
                                        buy_ratio=1.0,
                                        direction="HIGH TIGHT FLAG",
                                        is_range_breakout=True,
                                    )
                                    synthetic_htf.is_htf = True
                                    synthetic_htf.htf_risk_inr = HTF_RISK_INR
                                    synthetic_htf.htf_sl_pct = HTF_SL_PCT
                                    synthetic_htf.htf_trail_drop_pct = HTF_TRAIL_DROP_PCT
                                    synthetic_htf.confirm_turnover_inr = cum_turn + nxt_px * nxt_vol
                                    atr_by_sym_ts_dir[(sym, e_ts, "HIGH TIGHT FLAG")] = -(300.0 + HTF_SL_PCT)
                                    htf_sig_ts_by_sym_ts[(sym, e_ts)] = ts
                                    alerts_by_minute[e_ts].append((dg_lb * 10.0, synthetic_htf))
                                    all_day_alerts.append((dg_lb * 10.0, synthetic_htf))
                        elif el_h < HTF_MIN_BASE_BARS and high_p > hs_h["imp_hi"]:
                            hs_h["imp_hi"] = high_p

            if triggered or not (ENTRY_START <= t_obj < ENTRY_CUTOFF) or len(close_hist) < TREND_WINDOW + 1:
                continue

            day_gain_pct = ((close_p - prev_close) / prev_close) * 100.0
            climb_15m_pct = ((close_hist[-1] - close_hist[0]) / close_hist[0]) * 100.0
            path_len = sum(abs(close_hist[i] - close_hist[i - 1]) for i in range(1, len(close_hist)))
            net_move = close_hist[-1] - close_hist[0]
            smoothness = (net_move / path_len) if path_len > 0 else 0.0

            avg_15m_rvol = sum(rvol_hist) / len(rvol_hist)
            sum_15m_turn = sum(turn_hist)
            dist_from_high_pct = ((running_high - close_p) / running_high * 100.0) if running_high > 0 else 0.0

            if (
                ((session_open - prev_close) / prev_close) * 100.0 >= MIN_OPENING_GAP_PCT
                and close_p > open_p
                and close_p > session_open
                and (((close_p - session_open) / session_open) * 100.0) >= MIN_INTRADAY_GAIN_PCT
                and (or_high <= 0 or close_p > or_high)
                and (close_p > ema5 > ema15 > vwap)
                and MIN_DAY_GAIN_PCT <= day_gain_pct <= MAX_DAY_GAIN_PCT
                and MIN_15M_CLIMB_PCT <= climb_15m_pct <= MAX_15M_CLIMB_PCT
                and smoothness >= MIN_SMOOTHNESS
                and close_p <= MAX_ENTRY_PRICE
                and (((close_p - vwap) / vwap) * 100.0) <= MAX_VWAP_EXT_PCT
                and dist_from_high_pct <= MAX_DIST_FROM_HIGH_PCT
                and MIN_15M_AVG_RVOL <= avg_15m_rvol <= MAX_15M_AVG_RVOL
                and sum_15m_turn >= MIN_15M_TURNOVER_INR
                and min(list(close_hist)[5:]) > min(list(close_hist)[:5])
                and (not USE_HTF5_FILTER or htf5_bull)
            ):
                mins_from_open = max((t_obj.hour * 60 + t_obj.minute) - (9 * 60 + 15), 1)
                runway_mult = 120.0 / (mins_from_open + 60.0)
                liq_mult = math.log10(max(sum_15m_turn / 1000000.0, 1.5))
                score = (day_gain_pct ** 1.0) * (climb_15m_pct ** 1.6) * (smoothness ** 1.6) * (avg_15m_rvol ** 0.3) * runway_mult * liq_mult * 10.0
                if score < MIN_SCORE:
                    continue
                triggered = True
                entry_ts = ts
                entry_px = close_p
                entry_vol = vol
                confirm_turn_inr = cum_turn
                if CONFIRM_1BAR:
                    if bar_idx + 1 >= len(session_bars):
                        continue
                    nxt_bar = session_bars[bar_idx + 1]
                    nxt_px = float(nxt_bar["close"])
                    if nxt_px < close_p or nxt_px > MAX_ENTRY_PRICE:
                        continue
                    entry_ts = str(nxt_bar.get("timestamp", ts))
                    entry_px = nxt_px
                    entry_vol = int(nxt_bar.get("volume", vol))
                    confirm_turn_inr = cum_turn + nxt_px * int(nxt_bar.get("volume", 0) or 0)

                synthetic = SpikeAlert(
                    symbol=sym,
                    timestamp=entry_ts,
                    current_price=entry_px,
                    price_change_pct=((entry_px - prev_close) / prev_close) * 100.0,
                    current_volume=entry_vol,
                    avg_volume=avg_vol,
                    rvol=avg_15m_rvol,
                    buy_ratio=smoothness,
                    direction="GRADUAL CLIMBER",
                    is_range_breakout=True,
                )
                if current_strategy and CONFIRM_1BAR:
                    synthetic.confirmation_scale = breakout_scale(ts, close_p, atr_pct, nxt_bar)
                synthetic.confirm_turnover_inr = confirm_turn_inr
                atr_by_sym_ts[(sym, entry_ts)] = atr_pct
                alerts_by_minute[entry_ts].append((score, synthetic))
                all_day_alerts.append((score, synthetic))

    if stair_tracker is not None and raw_stair_by_ts and cat_engine is not None:
        _latest_g = {}
        for _g_ts in sorted(gain_by_ts.keys()):
            _latest_g.update(gain_by_ts[_g_ts])
            if _g_ts not in raw_stair_by_ts:
                continue
            for _rc in raw_stair_by_ts[_g_ts]:
                _fc = stair_tracker.finalize_rs30(_rc)
                if _fc is None:
                    continue
                _s_sym = _fc["symbol"]
                _cat_hit = cat_engine.get_catalyst(_s_sym, _g_ts) if ENABLE_P8_CATALYST else None
                _sec_hit = cat_engine.get_hot_sector(_s_sym, _latest_g)
                if not (_cat_hit or _sec_hit):
                    continue
                _st_alert = SpikeAlert(
                    symbol=_s_sym,
                    timestamp=_g_ts,
                    current_price=_fc["price"],
                    price_change_pct=_fc["day_gain_pct"],
                    current_volume=0,
                    avg_volume=0.0,
                    rvol=_fc["rvol_5m"],
                    buy_ratio=1.0,
                    direction="STAIRCASE RS BREAKOUT",
                    is_range_breakout=True,
                )
                atr_by_sym_ts_dir[(_s_sym, _g_ts, "STAIRCASE RS BREAKOUT")] = _fc["atr_pct"]
                alerts_by_minute[_g_ts].append((_fc["score"], _st_alert))
                all_day_alerts.append((_fc["score"], _st_alert))

    if verbose:
        print("\n" + "=" * 116)
        print(
            f"  SIMULATED EXECUTION LOG ({target_date}) — 1 SLOT x ₹{slot_cap:,.0f} "
            f"| MAX {MAX_TRADES_PER_DAY} TRADES/DAY | DAILY LOSS HALT: -₹{day_loss_cap:,.0f} ({time.time() - t0:.2f}s)"
        )
        print("=" * 116)

    bought_trades = []
    bought_syms = set()
    active_exit_ts = ""
    realized_pnl_today = 0.0
    realized_net_today = 0.0
    halted_today = False

    def simulate_trade_outcome(sym_name: str, entry_ts: str, buy_px: float, qty_shares: int, atr_pct: float = 1.0, decay_bars: int = DECAY_ROI_1_BARS):
        s_bars = session_bars_by_sym.get(sym_name, [])
        post_bars = [b for b in s_bars if str(b.get("timestamp", "")) > entry_ts]
        eod_px = float(s_bars[-1]["close"]) if s_bars else buy_px
        eod_ts = str(s_bars[-1].get("timestamp", entry_ts)) if s_bars else entry_ts
        is_htf = (-400.0 < atr_pct <= -300.0)
        is_short = (-300.0 < atr_pct <= -200.0)
        is_wash = (-200.0 < atr_pct <= -100.0)
        is_gap = (-100.0 < atr_pct < 0)
        sl_pct = (abs(atr_pct) - 300.0) if is_htf else ((abs(atr_pct) - 200.0) if is_short else ((abs(atr_pct) - 100.0) if is_wash else (abs(atr_pct) if is_gap else (min(max(ATR_SL_MULT * atr_pct, ATR_SL_MIN_PCT), ATR_SL_MAX_PCT) if ATR_SL_MULT else STOP_LOSS_PCT))))
        tr_drop = HTF_TRAIL_DROP_PCT if is_htf else (1.0 if is_short else (1.2 if is_wash else (0.65 if is_gap else (min(max(ATR_TRAIL_MULT * atr_pct, ATR_TRAIL_MIN_PCT), ATR_TRAIL_MAX_PCT) if ATR_TRAIL_MULT else TRAIL_DROP_PCT))))
        peak_px = buy_px
        exit_px = eod_px
        exit_ts = eod_ts
        reason = "EOD"

        for b_idx, b in enumerate(post_bars, 1):
            b_ts = str(b.get("timestamp", ""))
            hi, lo = float(b["high"]), float(b["low"])
            if is_short:
                if lo < peak_px:
                    peak_px = lo
                if sl_pct and hi >= buy_px * (1.0 + sl_pct / 100.0):
                    exit_px = buy_px * (1.0 + sl_pct / 100.0)
                    exit_ts = b_ts
                    reason = f"SHORT_SL(-{sl_pct:.2f}%)"
                    break
                rem_loss_budget = day_loss_cap + realized_pnl_today
                if rem_loss_budget > 0 and (hi - buy_px) * qty_shares >= rem_loss_budget:
                    exit_px = buy_px + (rem_loss_budget / qty_shares)
                    exit_ts = b_ts
                    reason = f"MAX_LOSS(-₹{day_loss_cap:,.0f})"
                    break
                if peak_px <= buy_px * 0.985 and hi >= buy_px * 0.997:
                    exit_px = buy_px * 0.997; exit_ts = b_ts; reason = "SHORT_BE(+0.30%)"; break
                if b_idx >= 35 and peak_px <= buy_px * 0.988 and hi >= buy_px * 0.993:
                    exit_px = buy_px * 0.993; exit_ts = b_ts; reason = "SHORT_DECAY(+0.70%)"; break
                if lo <= buy_px * 0.965:
                    exit_px = buy_px * 0.965; exit_ts = b_ts; reason = "SHORT_TP(+3.5%)"; break
                if peak_px <= buy_px * 0.980 and hi >= peak_px * 1.010:
                    exit_px = peak_px * 1.010; exit_ts = b_ts; reason = "SHORT_TRAIL(-1.0%)"; break
                continue
            prev_pk = peak_px
            # The first post-entry bar starts at the fill boundary in this
            # close-entry model. Its own high cannot activate a stop on its low.
            if not is_gap and not is_wash and not is_htf:
                floor = stalled_breakout_floor(buy_px, prev_pk, b_idx - 1)
                if floor and lo <= floor:
                    exit_px = min(float(b["open"]), floor)
                    exit_ts = b_ts
                    reason = "STALL_60M"
                    if sl_pct and exit_px <= buy_px * (1.0 - sl_pct / 100.0):
                        reason = f"ATR_SL(-{sl_pct:.2f}%)"
                    elif (buy_px - exit_px) * qty_shares >= day_loss_cap + realized_pnl_today:
                        reason = f"MAX_LOSS(-₹{day_loss_cap:,.0f})"
                    break
                if prev_pk < buy_px * 1.003 and lo <= buy_px * 0.995:
                    exit_px = min(float(b["open"]), buy_px * 0.995)
                    exit_ts = b_ts
                    reason = "NO_FT_SL(-0.50%)"
                    if sl_pct and exit_px <= buy_px * (1.0 - sl_pct / 100.0):
                        reason = f"ATR_SL(-{sl_pct:.2f}%)"
                    elif (buy_px - exit_px) * qty_shares >= day_loss_cap + realized_pnl_today:
                        reason = f"MAX_LOSS(-₹{day_loss_cap:,.0f})"
                    break
            if hi > peak_px:
                peak_px = hi
            gap_be_mult = 1.014 if (is_gap and sl_pct <= 0.60) else 1.020
            if is_gap and prev_pk >= buy_px * gap_be_mult and lo <= buy_px * 1.0035:
                exit_px = buy_px * 1.0035; exit_ts = b_ts; reason = "GAP_BE(+0.35%)"; break
            if sl_pct and lo <= buy_px * (1.0 - sl_pct / 100.0):
                exit_px = buy_px * (1.0 - sl_pct / 100.0)
                exit_ts = b_ts
                reason = f"{'HTF_SL' if is_htf else ('WASH_SL' if is_wash else ('GAP_SL' if is_gap else 'ATR_SL'))}(-{sl_pct:.2f}%)"
                break
            rem_loss_budget = day_loss_cap + realized_pnl_today
            if rem_loss_budget > 0 and (buy_px - lo) * qty_shares >= rem_loss_budget:
                exit_px = buy_px - (rem_loss_budget / qty_shares)
                exit_ts = b_ts
                reason = f"MAX_LOSS(-₹{day_loss_cap:,.0f})"
                break
            if is_gap:
                if peak_px >= buy_px * gap_be_mult and lo <= buy_px * 1.0035:
                    exit_px = buy_px * 1.0035; exit_ts = b_ts; reason = "GAP_BE(+0.35%)"; break
                if peak_px >= buy_px * 1.035:
                    eff_gt = 1.2 if peak_px >= buy_px * 1.060 else 1.8
                    if lo <= peak_px * (1.0 - eff_gt / 100.0):
                        exit_px = peak_px * (1.0 - eff_gt / 100.0); exit_ts = b_ts; reason = f"GAP_TRAIL(-{eff_gt:.1f}%)"; break
                if b_idx == 25 and peak_px < buy_px * 1.015:
                    exit_px = float(b["close"]); exit_ts = b_ts; reason = "GAP_TSTOP(25m)"; break
                continue
            if is_wash:
                if peak_px >= buy_px * 1.015 and lo <= buy_px * 1.003:
                    exit_px = buy_px * 1.003; exit_ts = b_ts; reason = "WASH_BE(+0.30%)"; break
                if b_idx >= 35 and peak_px >= buy_px * 1.012 and lo <= buy_px * 1.007:
                    exit_px = buy_px * 1.007; exit_ts = b_ts; reason = "WASH_DECAY(+0.70%)"; break
                if hi >= buy_px * 1.050:
                    exit_px = buy_px * 1.050; exit_ts = b_ts; reason = "WASH_TP(+5.0%)"; break
                if peak_px >= buy_px * 1.025 and lo <= peak_px * 0.988:
                    exit_px = peak_px * 0.988; exit_ts = b_ts; reason = "WASH_TRAIL(-1.2%)"; break
                continue
            if is_htf:
                if peak_px >= buy_px * (1.0 + HTF_TRAIL_ACTIVATE_PCT / 100.0):
                    eff_ht = HTF_PROG_TRAIL_DROP_PCT if peak_px >= buy_px * (1.0 + HTF_PROG_TRAIL_ACTIVATE_PCT / 100.0) else HTF_TRAIL_DROP_PCT
                    if lo <= peak_px * (1.0 - eff_ht / 100.0):
                        exit_px = peak_px * (1.0 - eff_ht / 100.0); exit_ts = b_ts; reason = f"HTF_TRAIL(-{eff_ht:.1f}%)"; break
                continue
            if TIER1_BE_ACTIVATE_PCT and peak_px >= buy_px * (1.0 + TIER1_BE_ACTIVATE_PCT / 100.0) and lo <= buy_px * (1.0 + TIER1_BE_LOCK_PCT / 100.0):
                exit_px = buy_px * (1.0 + TIER1_BE_LOCK_PCT / 100.0)
                exit_ts = b_ts
                reason = f"BE1(+{TIER1_BE_LOCK_PCT:.2f}%)"
                break
            if BREAKEVEN_ACTIVATE_PCT and peak_px >= buy_px * (1.0 + BREAKEVEN_ACTIVATE_PCT / 100.0) and lo <= buy_px * 1.0035:
                exit_px = buy_px * 1.0035
                exit_ts = b_ts
                reason = "BE(+0.35%)"
                break
            if decay_bars and b_idx >= decay_bars and peak_px >= buy_px * (1.0 + DECAY_ROI_1_PEAK_PCT / 100.0):
                if DECAY_ROI_1_PEAK_FRAC > 0 and prev_pk >= buy_px * (1.0 + DECAY_ROI_1_PEAK_PCT / 100.0):
                    lock_pct = max(DECAY_ROI_1_LOCK_PCT, (((prev_pk - buy_px) / buy_px) * 100.0) * DECAY_ROI_1_PEAK_FRAC)
                    lock_px = buy_px * (1.0 + lock_pct / 100.0)
                    if lo <= lock_px:
                        exit_px = lock_px; exit_ts = b_ts; reason = f"DYN_DECAY(+{lock_pct:.1f}%)"; break
                else:
                    lock_px = buy_px * (1.0 + DECAY_ROI_1_LOCK_PCT / 100.0)
                    if lo <= lock_px:
                        exit_px = lock_px; exit_ts = b_ts; reason = f"DECAY_{decay_bars}M(+{DECAY_ROI_1_LOCK_PCT:.1f}%)"; break
            if DECAY_ROI_2_BARS and b_idx >= DECAY_ROI_2_BARS and peak_px >= buy_px * (1.0 + DECAY_ROI_2_PEAK_PCT / 100.0):
                lock_px = buy_px * (1.0 + DECAY_ROI_2_LOCK_PCT / 100.0)
                if lo <= lock_px:
                    exit_px = lock_px; exit_ts = b_ts; reason = f"DECAY_90M(+{DECAY_ROI_2_LOCK_PCT:.1f}%)"; break
            if PER_TRADE_TP_PCT and hi >= buy_px * (1.0 + PER_TRADE_TP_PCT / 100.0):
                exit_px = buy_px * (1.0 + PER_TRADE_TP_PCT / 100.0); exit_ts = b_ts; reason = f"TP(+{PER_TRADE_TP_PCT:.1f}%)"; break
            rem_profit_target = (DAILY_PROFIT_LOCK_INR - realized_pnl_today) if DAILY_PROFIT_LOCK_INR else 0.0
            if rem_profit_target > 0 and (hi - buy_px) * qty_shares >= rem_profit_target:
                exit_px = buy_px + (rem_profit_target / qty_shares); exit_ts = b_ts; reason = f"PROFIT(+₹{DAILY_PROFIT_LOCK_INR:,.0f})"; break
            if TRAIL_ACTIVATE_PCT and peak_px >= buy_px * (1.0 + TRAIL_ACTIVATE_PCT / 100.0):
                eff_tr_drop = PROGRESSIVE_TRAIL_DROP_PCT if (PROGRESSIVE_TRAIL_ACTIVATE_PCT and peak_px >= buy_px * (1.0 + PROGRESSIVE_TRAIL_ACTIVATE_PCT / 100.0)) else tr_drop
                if lo <= peak_px * (1.0 - eff_tr_drop / 100.0):
                    exit_px = peak_px * (1.0 - eff_tr_drop / 100.0)
                    exit_ts = b_ts
                    pk_pct = ((peak_px - buy_px) / buy_px) * 100.0
                    reason = f"ATR_TRAIL(+{pk_pct:.1f}%)"
                    break
            if DOA_STALL_MINUTES and b_idx == DOA_STALL_MINUTES and peak_px < buy_px * (1.0 + DOA_STALL_MIN_PEAK_PCT / 100.0) and float(b["close"]) < buy_px:
                exit_px = float(b["close"]); exit_ts = b_ts; reason = f"DOA({DOA_STALL_MINUTES}m)"; break
            if TIME_STOP_MINUTES and b_idx == TIME_STOP_MINUTES and peak_px < buy_px * (1.0 + TIME_STOP_MIN_PEAK_PCT / 100.0):
                exit_px = float(b["close"]); exit_ts = b_ts; reason = f"TSTOP({TIME_STOP_MINUTES}m)"; break

        if reason == "EOD" and parse_bar_time(exit_ts) != EOD_EXIT_TIME:
            warnings.warn(f"{sym_name} {exit_ts}: missing 15:29 IST candle. "
                          "EOD exit uses the last available quote. Treat results as incomplete.")
        pnl_val = ((buy_px - exit_px) if is_short else (exit_px - buy_px)) * qty_shares
        return exit_ts, exit_px, peak_px, pnl_val, reason

    test_rising = current_strategy or (replay is not None and replay.rule == "rising")
    first_top = {}
    rank_at_ts = {}
    for l_ts, l_items in leaderboard_snaps.items():
        l_items.sort(key=lambda x: x[0], reverse=True)
        rank_at_ts[l_ts] = {s_nm: r_i for r_i, (_, s_nm) in enumerate(l_items, 1)}
        if test_rising:
            for _, name in l_items[:5]:
                # Symbols arrive in batches, so dictionary insertion order is not time order.
                first_top[name] = min(first_top.get(name, l_ts), l_ts)

    htf_rank_at_ts = {}
    for l_ts, l_items in htf_lb_snaps.items():
        l_items.sort(key=lambda x: x[0], reverse=True)
        htf_rank_at_ts[l_ts] = {s_nm: r_i for r_i, (_, s_nm) in enumerate(l_items, 1)}

    loser_rank_at_ts = {}
    for l_ts, l_items in loser_snaps.items():
        l_items.sort(key=lambda x: x[0])
        loser_rank_at_ts[l_ts] = {s_nm: r_i for r_i, (_, s_nm) in enumerate(l_items, 1)}

    min_brd_at_ts = {}
    brd_slope15_at_ts = {}
    _min_to_brd = {}
    _first_brd = None
    _run_min_b = 1.0
    for _b_ts in sorted(breadth_tot.keys()):
        _bt = parse_bar_time(_b_ts) or dtime(9, 15)
        _bm = _bt.hour * 60 + _bt.minute
        if breadth_tot[_b_ts] > 0:
            _cb = breadth_grn[_b_ts] / breadth_tot[_b_ts]
            if _bt >= dtime(9, 30) and _cb < _run_min_b:
                _run_min_b = _cb
            _min_to_brd[_bm] = _cb
            if _first_brd is None:
                _first_brd = _cb
            _ref_m = max(9 * 60 + 15, _bm - 15)
            _ref_b = _min_to_brd.get(_ref_m)
            if _ref_b is None:
                _prev_ms = [m for m in _min_to_brd if m <= _ref_m]
                _ref_b = _min_to_brd[max(_prev_ms)] if _prev_ms else _first_brd
            brd_slope15_at_ts[_b_ts] = _cb - _ref_b
        min_brd_at_ts[_b_ts] = _run_min_b

    _sorted_g_ts = sorted(gain_by_ts.keys())
    _g_ptr = 0
    _latest_gain_map = {}

    sl_count = 0
    short_count = 0
    htf_count = 0
    for ts in sorted(alerts_by_minute.keys()):
        while _g_ptr < len(_sorted_g_ts) and _sorted_g_ts[_g_ptr] <= ts:
            _latest_gain_map.update(gain_by_ts[_sorted_g_ts[_g_ptr]])
            _g_ptr += 1
        if replay is not None and ts < active_exit_ts:
            continue
        if active_exit_ts and ts >= active_exit_ts:
            active_exit_ts = ""
            if (day_loss_cap + realized_pnl_today) < min_rem_loss or (DAILY_PROFIT_LOCK_INR and realized_pnl_today >= DAILY_PROFIT_LOCK_INR - 1.0):
                halted_today = True

        batch = sorted(
            alerts_by_minute[ts],
            key=lambda x: (4 if x[1].direction == "HIGH TIGHT FLAG" else (3 if x[1].direction == "STAIRCASE RS BREAKOUT" else (2 if x[1].direction in ("TOP LOSER SHORT", "VREV THRUST LONG") else (1 if x[1].direction == "TOP GAINER SURGE" else 0))), -x[0]),
        )
        if verbose:
            print(f"\n[>>> {ts} | {len(batch)} Surge(s) Sorted by Score <<<]")
        b_tot_cur = breadth_tot[ts]
        b_ratio_cur = (breadth_grn[ts] / b_tot_cur) if b_tot_cur > 0 else 1.0
        cushioned_weak_brd = (
            WEAK_BREADTH_EXC_ENABLED
            and len(bought_trades) > 0
            and sl_count == 0
            and realized_net_today >= exc_cushion_inr
            and b_tot_cur > 0
            and (WEAK_BREADTH_EXC_MIN_BREADTH <= b_ratio_cur < MIN_MARKET_BREADTH_PCT)
        )
        # Do not let ten ineligible alerts crowd a valid candidate out of the scan.
        for rank_idx, (score, a) in enumerate(batch, 1):
            if not a.confirmation_scale:
                continue
            is_exc_trade = False
            tag = "[GAP]" if a.direction == "OPENING GAP SURGE" else ("[WASH]" if a.direction == "PM WASHOUT RECLAIM" else ("[HTF]" if a.direction == "HIGH TIGHT FLAG" else ("[SHORT]" if a.direction == "ORL BREAKDOWN SHORT" else ("[TOP]" if a.direction == "TOP GAINER SURGE" else ("[TOP_L]" if a.direction == "TOP LOSER SHORT" else ("[VREV]" if a.direction == "VREV THRUST LONG" else ("[STAIR]" if a.direction == "STAIRCASE RS BREAKOUT" else "[VOL]")))))))
            action = ""
            req_brd = EARLY_MIN_MARKET_BREADTH_PCT if ((parse_bar_time(ts) or dtime(10, 0)) <= dtime(9, 21)) else MIN_MARKET_BREADTH_PCT
            cat_hit_cur = cat_engine.get_catalyst(a.symbol, ts) if (ENABLE_P8_CATALYST and cat_engine is not None) else None
            early = None
            if test_rising and a.direction == "TOP GAINER SURGE":
                early = rising_signal(a.symbol, top_sig_ts_by_sym_ts[(a.symbol, ts)], ts,
                                      rank_at_ts, first_top, b_ratio_cur, len(bought_trades))
                if not ENABLE_STANDALONE_TOP_SLEEVE and early is None:
                    continue
            if a.current_price > slot_cap:
                action = f"  --> [SKIPPED: > ₹{slot_cap:,.0f} slot]"
            elif sl_count >= MAX_SL_PER_DAY or (halted_today):
                action = f"  --> [HALTED: Daily loss limit -₹{day_loss_cap:,.0f} hit]"
            elif len(bought_trades) >= MAX_TRADES_PER_DAY:
                action = f"  --> [SKIPPED: Max {MAX_TRADES_PER_DAY} trades/day reached]"
            elif active_exit_ts and ts < active_exit_ts:
                action = f"  --> [SKIPPED: Slot busy until {active_exit_ts.split(' ')[1]}]"
            elif a.direction == "PM WASHOUT RECLAIM" and len(bought_trades) > 0:
                action = "  --> [SKIPPED: Flat-day backup only (trades_today > 0)]"
            elif a.direction == "PM WASHOUT RECLAIM" and breadth_tot[ts] > 0 and not (WASH_MIN_BREADTH_PCT <= (breadth_grn[ts] / breadth_tot[ts]) < MIN_MARKET_BREADTH_PCT):
                action = f"  --> [SKIPPED: Wash Breadth {breadth_grn[ts] / breadth_tot[ts]:.1%} outside 15%-50%]"
            elif a.direction == "ORL BREAKDOWN SHORT" and score < SHORT_MIN_SCORE:
                action = f"  --> [SKIPPED: Short Score {score:.1f} < {SHORT_MIN_SCORE:.1f}]"
            elif a.direction == "ORL BREAKDOWN SHORT" and short_count >= MAX_SHORT_TRADES_PER_DAY:
                action = f"  --> [SKIPPED: Max {MAX_SHORT_TRADES_PER_DAY} shorts/day reached]"
            elif a.direction == "ORL BREAKDOWN SHORT" and breadth_tot[ts] > 0 and not (SHORT_MIN_MARKET_BREADTH_PCT <= (breadth_grn[ts] / breadth_tot[ts]) < SHORT_MAX_MARKET_BREADTH_PCT):
                action = f"  --> [SKIPPED: Short Breadth {breadth_grn[ts] / breadth_tot[ts]:.1%} outside 8%-32%]"
            elif a.direction == "TOP GAINER SURGE" and top_gainer_tracker.get((a.symbol, target_date), False):
                action = "  --> [SKIPPED: [TOP] already triggered for symbol today]"
            elif a.direction == "TOP GAINER SURGE" and breadth_tot[ts] > 0 and (breadth_grn[ts] / breadth_tot[ts]) < TOP_GAINER_MIN_BREADTH_PCT and not cat_hit_cur:
                action = f"  --> [SKIPPED: [TOP] Crash Breadth {breadth_grn[ts] / breadth_tot[ts]:.1%} < {TOP_GAINER_MIN_BREADTH_PCT:.0%}]"
            elif a.direction == "TOP GAINER SURGE" and len(bought_trades) > 0 and not (
                (
                    a.rvol >= 4.0
                    and a.price_change_pct <= 9.5
                    and score >= 400.0
                    and a.current_price >= 100.0
                    and (dtime(10, 15) <= (parse_bar_time(ts) or dtime(10, 0)) <= dtime(13, 15))
                )
                or cushioned_weak_brd
            ):
                action = "  --> [SKIPPED: Secondary [TOP] requires 10:15-13:15, RVOL>=4x, DG<=9.5%, Sc>=400]"
            elif a.direction == "TOP GAINER SURGE" and early is None and rank_at_ts.get(top_sig_ts_by_sym_ts.get((a.symbol, ts), ts), {}).get(a.symbol, 999) > TOP_GAINER_MAX_RANK:
                action = f"  --> [SKIPPED: Outside Top {TOP_GAINER_MAX_RANK} NSE Gainers]"
            elif a.direction == "TOP LOSER SHORT" and top_loser_tracker.get((a.symbol, target_date), False):
                action = "  --> [SKIPPED: [TOP_L] already triggered for symbol today]"
            elif a.direction == "TOP LOSER SHORT" and short_count >= MAX_SHORT_TRADES_PER_DAY:
                action = f"  --> [SKIPPED: Max {MAX_SHORT_TRADES_PER_DAY} short trades/day reached]"
            elif a.direction == "TOP LOSER SHORT" and len(bought_trades) > 0 and realized_pnl_today >= RECOV_UNLOCK_MAX_REALIZED_INR:
                action = "  --> [SKIPPED: [TOP_L] idle/recovery slot only]"
            elif a.direction == "TOP LOSER SHORT" and breadth_tot[ts] > 0 and (breadth_grn[ts] / breadth_tot[ts]) > TOP_LOSER_MAX_BREADTH_PCT:
                action = f"  --> [SKIPPED: [TOP_L] Breadth {breadth_grn[ts] / breadth_tot[ts]:.1%} > {TOP_LOSER_MAX_BREADTH_PCT:.0%}]"
            elif a.direction == "TOP LOSER SHORT" and loser_rank_at_ts.get(top_l_sig_ts_by_sym_ts.get((a.symbol, ts), ts), {}).get(a.symbol, 999) > TOP_LOSER_MAX_RANK:
                action = f"  --> [SKIPPED: Outside Top {TOP_LOSER_MAX_RANK} NSE Losers]"
            elif a.direction == "VREV THRUST LONG" and len(bought_trades) > 0 and realized_pnl_today >= RECOV_UNLOCK_MAX_REALIZED_INR:
                action = "  --> [SKIPPED: [VREV] idle/recovery slot only]"
            elif a.direction == "VREV THRUST LONG" and not (min_brd_at_ts.get(ts, 1.0) < VREV_MAX_MIN_BREADTH_PCT and breadth_tot[ts] > 0 and (breadth_grn[ts] / breadth_tot[ts]) >= min_brd_at_ts.get(ts, 1.0) + VREV_MIN_BREADTH_THRUST_PCT):
                action = f"  --> [SKIPPED: [VREV] Breadth thrust below +{VREV_MIN_BREADTH_THRUST_PCT:.0%} from <{VREV_MAX_MIN_BREADTH_PCT:.0%} low]"
            elif a.direction == "STAIRCASE RS BREAKOUT" and breadth_tot[ts] > 0 and b_ratio_cur < STAIR_MIN_BREADTH_PCT:
                action = f"  --> [SKIPPED: [STAIR] Breadth {b_ratio_cur:.1%} < {STAIR_MIN_BREADTH_PCT:.0%}]"
            elif a.direction == "HIGH TIGHT FLAG" and htf_count >= HTF_MAX_TRADES_PER_DAY:
                action = f"  --> [SKIPPED: Max {HTF_MAX_TRADES_PER_DAY} [HTF] trade/day reached]"
            elif a.direction == "HIGH TIGHT FLAG" and realized_net_today > 0.0:
                action = "  --> [SKIPPED: [HTF] No-giveback guard (day already green)]"
            elif a.direction == "HIGH TIGHT FLAG" and not ((b_tot_cur > 0 and b_ratio_cur < HTF_MAX_BREADTH_PCT) or (HTF_ENABLE_POST_BASE_NON_GREEN and len(bought_trades) > 0 and realized_net_today <= 0.0)):
                action = f"  --> [SKIPPED: [HTF] Breadth {b_ratio_cur:.1%} >= {HTF_MAX_BREADTH_PCT:.0%} (no prior non-green trade)]"
            elif a.direction == "HIGH TIGHT FLAG" and htf_rank_at_ts.get(htf_sig_ts_by_sym_ts.get((a.symbol, ts), ts), {}).get(a.symbol, 999) > HTF_MAX_RANK:
                action = f"  --> [SKIPPED: [HTF] Outside Top {HTF_MAX_RANK} NSE Gainers]"
            elif a.direction not in ("PM WASHOUT RECLAIM", "HIGH TIGHT FLAG", "ORL BREAKDOWN SHORT", "TOP GAINER SURGE", "TOP LOSER SHORT", "VREV THRUST LONG", "STAIRCASE RS BREAKOUT") and req_brd > 0 and breadth_tot[ts] > 0 and (breadth_grn[ts] / breadth_tot[ts]) < req_brd and not cat_hit_cur and not (a.direction == "GRADUAL CLIMBER" and ((b_ratio_cur >= VOL_TOP5_BYPASS_MIN_BREADTH and rank_at_ts.get(ts, {}).get(a.symbol, 999) <= TOP_GAINER_MAX_RANK) or cushioned_weak_brd)):
                action = f"  --> [SKIPPED: Market Breadth {breadth_grn[ts] / breadth_tot[ts]:.1%} < {req_brd:.0%}]"
            elif recovery and not recovery_allows_entry(sl_count, b_ratio_cur if b_tot_cur else None):
                recovery_skips += 1
                action = f"  --> [SKIPPED: Market breadth after stop {b_ratio_cur:.1%}]"
            elif profit_guard and not profit_allows_entry(
                    realized_net_today, active_eq,
                    b_ratio_cur if b_tot_cur and b_tot_cur >= .80 * len(historical_data) else None):
                profit_skips += 1
                action = "  --> [SKIPPED: Insufficient market participation after profit]"
            elif a.symbol not in bought_syms:
                if a.direction == "TOP GAINER SURGE" and len(bought_trades) > 0:
                    std_sec_ok = (
                        a.rvol >= 4.0
                        and a.price_change_pct <= 9.5
                        and score >= 400.0
                        and a.current_price >= 100.0
                        and (dtime(10, 15) <= (parse_bar_time(ts) or dtime(10, 0)) <= dtime(13, 15))
                    )
                    is_exc_trade = (not std_sec_ok) and cushioned_weak_brd
                elif a.direction == "GRADUAL CLIMBER" and req_brd > 0 and breadth_tot[ts] > 0 and (breadth_grn[ts] / breadth_tot[ts]) < req_brd and cushioned_weak_brd and not cat_hit_cur and not (b_ratio_cur >= VOL_TOP5_BYPASS_MIN_BREADTH and rank_at_ts.get(ts, {}).get(a.symbol, 999) <= TOP_GAINER_MAX_RANK):
                    is_exc_trade = True
                if is_exc_trade:
                    tag = "[EXC-TOP]" if a.direction == "TOP GAINER SURGE" else "[EXC-VOL]"
                if a.direction == "TOP GAINER SURGE":
                    top_gainer_tracker[(a.symbol, target_date)] = True
                if a.direction == "TOP LOSER SHORT":
                    top_loser_tracker[(a.symbol, target_date)] = True
                atr_val = atr_by_sym_ts_dir.get((a.symbol, ts, a.direction), atr_by_sym_ts.get((a.symbol, ts), 1.0))
                sl_est = (abs(atr_val) - 300.0) if atr_val <= -300.0 else ((abs(atr_val) - 200.0) if atr_val <= -200.0 else ((abs(atr_val) - 100.0) if atr_val <= -100.0 else (abs(atr_val) if atr_val < 0 else min(max(ATR_SL_MULT * atr_val, ATR_SL_MIN_PCT), ATR_SL_MAX_PCT))))
                base_slot = slot_cap * (WEAK_BREADTH_EXC_SLOT_MULT if is_exc_trade else 1.0)
                if UNTHROTTLED_SLOT and realized_pnl_today >= 0.0:
                    eff_slot = base_slot + (realized_pnl_today if RECYCLE_INTRADAY_PROFIT else 0.0)
                else:
                    rem_room = max((day_loss_cap + realized_pnl_today) - (active_eq * 0.0006), 0.0)
                    eff_slot = min(base_slot, rem_room / (sl_est / 100.0)) if sl_est > 0 else base_slot
                if a.direction == "HIGH TIGHT FLAG" and sl_est > 0:
                    _htf_r = HTF_POST_SL_RISK_INR if sl_count > 0 else HTF_RISK_INR
                    eff_slot = min(eff_slot, _htf_r / (sl_est / 100.0))
                if current_strategy:
                    eff_slot *= (1.0 if (FULL_CONFIRMATION_SCALE and a.confirmation_scale > 0) else a.confirmation_scale)
                    if replay is None:
                        eff_slot = first_top_budget(eff_slot, a.direction, len(bought_trades))
                a3_capped = False
                if ENABLE_BREADTH_SECTOR_SIZING and b_tot_cur > 0:
                    _b_slope15 = brd_slope15_at_ts.get(ts, 0.0)
                    _hot_sec = cat_engine.get_hot_sector(a.symbol, _latest_gain_map) if cat_engine is not None else None
                    if _b_slope15 < BREADTH_SLOPE15_HALF_THRESHOLD and not _hot_sec:
                        _a3_cap = base_slot * BREADTH_SECTOR_SLOT_MULT
                        if replay is not None and replay.rule in ("half_first_top", "rising", "confirmed", "retention", "recovery", "profit"):
                            _eff_after_top = first_top_budget(eff_slot, a.direction, len(bought_trades))
                            if _eff_after_top > _a3_cap > 0:
                                eff_slot *= (_a3_cap / _eff_after_top)
                                a3_capped = True
                        elif eff_slot > _a3_cap:
                            eff_slot = _a3_cap
                            a3_capped = True
                if ENABLE_EXHAUSTION_FILTER:
                    _exh_src = eod_source_data if eod_source_data is not None else historical_data
                    _exh_map = get_cached_exhaustion_map(
                        _exh_src, target_date,
                        max_oc_pct=MAX_PRIOR_DAY_OC_PCT,
                        max_2sess_cc_pct=MAX_PRIOR_2SESS_CC_PCT,
                    )
                    _exh_info = _exh_map.get(a.symbol)
                    if _exh_info and _exh_info[2]:
                        if verbose:
                            print(f"  #{rank_idx:<2} {tag} {a.symbol:<12} | ₹{a.current_price:>8.2f}  --> [SKIPPED: {_exh_info[2]}]")
                        continue
                if a.direction in ("TOP GAINER SURGE", "GRADUAL CLIMBER") and MAX_MOM_TURNOVER_CR > 0:
                    _turn_cr = getattr(a, "confirm_turnover_inr", 0.0) / 1e7
                    if _turn_cr > MAX_MOM_TURNOVER_CR:
                        if ENFORCE_MOM_TURNOVER_CAP:
                            if verbose:
                                print(f"  #{rank_idx:<2} {tag} {a.symbol:<12} | ₹{a.current_price:>8.2f}  --> [TURN-SKIP: ₹{_turn_cr:.1f}Cr > ₹{MAX_MOM_TURNOVER_CR:.0f}Cr]")
                            continue
                        if verbose:
                            print(f"  #{rank_idx:<2} {tag} {a.symbol:<12} | ₹{a.current_price:>8.2f}  --> [TURN-SHADOW: ₹{_turn_cr:.1f}Cr > ₹{MAX_MOM_TURNOVER_CR:.0f}Cr]")
                buy_ts, buy_price = ts, a.current_price
                _cur_slope15 = brd_slope15_at_ts.get(ts, 0.0) if b_tot_cur > 0 else 0.0
                a.breadth_slope15 = _cur_slope15
                _eff_decay = (
                    DECAY_ROI_1_FADE_BARS
                    if (DECAY_ROI_1_FADE_BARS and _cur_slope15 < DECAY_ROI_1_FADE_SLOPE)
                    else DECAY_ROI_1_BARS
                )
                if replay is not None:
                    trade = replay.simulate(a, ts, eff_slot, atr_val, day_loss_cap + realized_pnl_today,
                                            prior_entries=len(bought_trades))
                    if trade is None:
                        continue
                    buy_ts, buy_price, qty, exit_ts, exit_px, peak_px, reason = trade
                    pnl_val = (exit_px - buy_price) * qty
                else:
                    qty = int(eff_slot // a.current_price)
                    if qty < 1:
                        if verbose:
                            print(f"  #{rank_idx:<2} {tag} {a.symbol:<12} | ₹{a.current_price:>8.2f} | Gain: {a.price_change_pct:+6.2f}% | RVOL: {a.rvol:6.2f}x | Score: {score:8.2f}  --> [SKIPPED: Safe slot ₹{eff_slot:,.0f} < share price]")
                        continue
                    exit_ts, exit_px, peak_px, pnl_val, reason = simulate_trade_outcome(a.symbol, ts, a.current_price, qty, atr_val, decay_bars=_eff_decay)
                tr_fee = simulated_fees(buy_price, exit_px, qty)
                prev_net_today = realized_net_today
                realized_pnl_today += pnl_val
                realized_net_today += (pnl_val - tr_fee)
                if reason == "SL" or "SL(" in str(reason):
                    sl_count += 1
                    if is_exc_trade or (giveback_guard_inr > 0 and prev_net_today >= giveback_guard_inr):
                        halted_today = True
                if a.direction in ("ORL BREAKDOWN SHORT", "TOP LOSER SHORT"): short_count += 1
                if a.direction == "HIGH TIGHT FLAG": htf_count += 1
                bought_syms.add(a.symbol)
                active_exit_ts = exit_ts
                bought_trades.append({
                    "symbol": a.symbol,
                    "buy_ts": buy_ts,
                    "exit_ts": exit_ts,
                    "buy_price": buy_price,
                    "fee": tr_fee,
                    "exit_price": exit_px,
                    "peak_price": peak_px,
                    "qty": qty,
                    "pnl": pnl_val,
                    "reason": reason,
                    "score": score,
                    "type": "[RISING]" if early else tag,
                })
                side_lbl = "SHORT" if a.direction in ("ORL BREAKDOWN SHORT", "TOP LOSER SHORT") else "BUY"
                a3_note = " [A3-50%]" if a3_capped else ""
                action = (
                    f"  --> [{side_lbl} #{len(bought_trades)}/{MAX_TRADES_PER_DAY} @ ₹{buy_price:.2f} x {qty}{a3_note} "
                    f"-> Exit {exit_ts.split(' ')[1]} @ ₹{exit_px:.2f} ({reason}) | P&L: ₹{pnl_val:+,.2f}]"
                )
            if verbose:
                print(
                    f"  #{rank_idx:<2} {tag} {a.symbol:<12} | ₹{a.current_price:>8.2f} "
                    f"| Gain: {a.price_change_pct:+6.2f}% | RVOL: {a.rvol:6.2f}x | Score: {score:8.2f}{action}"
                )

    if verbose:
        all_day_alerts.sort(key=lambda x: x[0], reverse=True)
        print("\n" + "=" * 104)
        print(f"  FULL SESSION TOP 20 SURGES ({target_date})")
        print("=" * 104)
        for idx, (score, a) in enumerate(all_day_alerts[:20], 1):
            t_only = a.timestamp.split(" ")[1]
            tag = "[GAP]" if a.direction == "OPENING GAP SURGE" else ("[WASH]" if a.direction == "PM WASHOUT RECLAIM" else ("[HTF]" if a.direction == "HIGH TIGHT FLAG" else ("[SHORT]" if a.direction == "ORL BREAKDOWN SHORT" else ("[TOP]" if a.direction == "TOP GAINER SURGE" else ("[TOP_L]" if a.direction == "TOP LOSER SHORT" else ("[VREV]" if a.direction == "VREV THRUST LONG" else ("[STAIR]" if a.direction == "STAIRCASE RS BREAKOUT" else "[VOL]")))))))
            skip_note = "" if a.current_price <= slot_cap else f" [> ₹{slot_cap:,.0f} slot]"
            print(
                f"#{idx:<3} {t_only:<9} {tag} {a.symbol:<12} | ₹{a.current_price:>8.2f} "
                f"| Gain: {a.price_change_pct:+6.2f}% | RVOL: {a.rvol:6.2f}x | Score: {score:8.2f}{skip_note}"
            )

    total_invested = sum(tr["buy_price"] * tr["qty"] for tr in bought_trades)
    total_fees = sum(tr["fee"] for tr in bought_trades)
    total_pnl = sum(tr["pnl"] for tr in bought_trades)

    if verbose:
        eod_top20 = compute_eod_gainers(eod_source_data or historical_data, target_date, top_n=20)
        print("\n" + "=" * 124)
        print(f"  TRUE EOD TOP 20 GAINERS ({target_date}) — RANKED BY % VS PREV CLOSE")
        print("=" * 124)
        if not eod_top20:
            print("  No EOD gainer data available.")
        else:
            print(f"{'Rank':<5} {'Symbol':<12} {'PrevClose':>10} {'LastClose':>10} {'EOD Gain%':>10} {'Turnover':>12} {'Bars':>6}")
            print("-" * 124)
            for idx, r in enumerate(eod_top20, 1):
                print(
                    f"#{idx:<4} {r['symbol']:<12} ₹{r['prev_close']:>9.2f} ₹{r['last_close']:>9.2f} "
                    f"{r['gain_pct']:>+9.2f}% ₹{r['turnover_cr']:>9.2f}Cr {r['bars']:>6}"
                )
        print("=" * 124)
        print(f"  BOT TRADES EXECUTED ({target_date}) — MAX {MAX_TRADES_PER_DAY} TRADES/DAY | DAILY LOSS HALT: -₹{day_loss_cap:,.0f}")
        print("=" * 124)
        if not bought_trades:
            print("  No positions bought.")
        else:
            print(
                f"{'#':<4} {'Symbol':<11} {'BuyTime':<9} {'BuyPx':>8} {'Qty':>5} {'PeakPx':>8} {'Peak%':>7} "
                f"{'ExitTime':<9} {'ExitPx':>8} {'Reason':<13} {'Ret%':>7} {'Gross P&L':>11}"
            )
            print("-" * 124)
            for idx, tr in enumerate(bought_trades, 1):
                buy_px, exit_px, peak_px, qty, pnl = tr["buy_price"], tr["exit_price"], tr["peak_price"], tr["qty"], tr["pnl"]
                is_sh_tr = (tr.get("type") in ("[SHORT]", "[TOP_L]"))
                ret_pct = (((buy_px - exit_px) if is_sh_tr else (exit_px - buy_px)) / buy_px) * 100.0
                peak_pct = (((buy_px - peak_px) if is_sh_tr else (peak_px - buy_px)) / buy_px) * 100.0
                print(
                    f"#{idx:<3} {tr['symbol']:<11} {tr['buy_ts'].split(' ')[1]:<9} ₹{buy_px:>7.2f} {qty:>5} "
                    f"₹{peak_px:>7.2f} {peak_pct:+6.2f}% {tr['exit_ts'].split(' ')[1]:<9} ₹{exit_px:>7.2f} "
                    f"{tr['reason']:<13} {ret_pct:+6.2f}% ₹{pnl:>+10,.2f}"
                )
            est_cost = total_fees
            net_after_fees = total_pnl - est_cost
            total_ret_pct = (net_after_fees / slot_cap * 100.0) if slot_cap > 0 else 0.0
            print("-" * 124)
            print(
                f"[*] Slot: ₹{slot_cap:,.0f} | Trades: {len(bought_trades)}/{MAX_TRADES_PER_DAY} "
                f"| Gross: ₹{total_pnl:+,.2f} | Estimated order costs: -₹{est_cost:,.2f} "
                f"| Net Take-Home: ₹{net_after_fees:+,.2f} ({total_ret_pct:+.2f}%)"
            )
        print("=" * 124)

    return {
        "date": target_date,
        "trades": bought_trades,
        "alerts": all_day_alerts,
        "invested": total_invested,
        "fees": total_fees,
        "recovery_skips": recovery_skips,
        "profit_skips": profit_skips,
        # End-of-day ranks are diagnostic only. Never feed them back into decisions.
        "leaders": [sym for sym, rank in rank_at_ts.get(target_date + " 15:29:00", {}).items() if rank <= 10],
        "pnl": total_pnl,
    }


def main():
    if not TOKEN_MAP_FILE.exists():
        raise FileNotFoundError("token_map.json not found. Run token_resolver.py first.")

    sym_to_tok = json.loads(TOKEN_MAP_FILE.read_text(encoding="utf-8"))
    raw_args = sys.argv[1:]
    refresh_hdfc = any(a.lower() in ("--refresh", "-r", "refresh") for a in raw_args)
    pull_today = any(a.lower() in ("--pull-today", "--backfill", "pull-today") for a in raw_args)

    symbol_filter = None
    pkl_path = None
    filtered_args = []
    i = 0
    while i < len(raw_args):
        arg = raw_args[i]
        if arg.lower() in ("--refresh", "-r", "refresh", "--pull-today", "--backfill", "pull-today"):
            i += 1
            continue
        if arg.lower() == "--pkl":
            if i + 1 < len(raw_args) and raw_args[i + 1].lower().endswith(".pkl"):
                pkl_path = raw_args[i + 1]
                i += 2
            else:
                pkl_path = "hdfc_history_cache.pkl"
                i += 1
            continue
        if arg.lower() in ("--symbol", "-s") and i + 1 < len(raw_args):
            symbol_filter = raw_args[i + 1].strip().upper()
            i += 2
            continue
        filtered_args.append(arg)
        i += 1

    if pull_today:
        import os
        from datetime import datetime, timedelta, timezone
        candle_url = os.getenv("HDFC_CANDLE_URL", "").strip()
        if candle_url:
            try:
                from historical_loader import pull_historical_to_cache
                today_str = datetime.now(timezone(timedelta(hours=5, minutes=30))).strftime("%Y-%m-%d")
                counts = pull_historical_to_cache(list(sym_to_tok.keys()), today_str, candle_url=candle_url)
                print(f"[+] API candle pull ({today_str}): added {sum(counts.values())} bars across {len(counts)} symbols.")
            except Exception as exc:
                print(f"[!] API candle pull skipped ({exc}); continuing with local cache.")
        else:
            print("[!] No historical candle REST endpoint configured for InvestRight API; using hdfc_history_cache.pkl "
                  "(record live ticks via `python stream_tracker.py --record-only`).")
    if "--coverage" in filtered_args:
        day = next((a for a in filtered_args if a not in ("all", "--coverage")), None)
        report_coverage(list(sym_to_tok), day)
        return
    try:
        if pkl_path is not None:
            import pickle
            with open(pkl_path, "rb") as _pf:
                _raw_pkl = pickle.load(_pf)
            _syms = {symbol_filter} if symbol_filter else set(sym_to_tok.keys())
            historical_data = {
                k: v for k, v in (_raw_pkl.items() if isinstance(_raw_pkl, dict) else [])
                if k in _syms
            }
            print(f"[*] Loaded pickle cache: {pkl_path} ({len(historical_data)} symbols)")
        else:
            historical_data = load_hdfc_backtest_data(list(sym_to_tok.keys()), refresh_from_hdfc=refresh_hdfc)
    except FileNotFoundError as e:
        raise SystemExit(str(e)) from None
    all_dates = sorted({
        str(b.get("timestamp", "")).split(" ")[0]
        for bars in historical_data.values()
        for b in bars
        if " " in str(b.get("timestamp", ""))
    })

    if len(all_dates) < 2:
        raise SystemExit("Record at least two InvestRight sessions. The first supplies prior bars.")
    # Use the same next-minute, gap-aware fill model as the paired paper replay.
    from compare_exits import split_days, prepare_session, Replay
    days = split_days(historical_data)
    previous = dict(zip(all_dates[1:], all_dates))
    print("[*] Paper replay | next-minute entries | 5 bps per side | INR 20 per order plus estimated charges")

    def run_session(day, verbose, equity=BASE_CAPITAL):
        history, rows = prepare_session(days.get(previous.get(day), {}), days.get(day, {}))
        model = Replay(rows, "profit", 5)
        if history:
            result = run_ranked_backtest(history, day, verbose=verbose, day_equity=equity, replay=model, eod_source_data=historical_data)
            if not model.problem:
                return result
        print(f"[!] Excluded {day} from totals: {model.problem or 'no usable prior close or opening bars'}")
        return None

    if symbol_filter:
        print(f"\n[*] Running single-symbol Combo A inspection for {symbol_filter} across {len(all_dates) - 1} sessions...")
        hits = 0
        for d in all_dates[1:]:
            res = run_session(d, False)
            if res is None:
                continue
            sym_alerts = [(sc, a) for sc, a in res["alerts"] if a.symbol == symbol_filter]
            sym_trades = [t for t in res["trades"] if t["symbol"] == symbol_filter]
            if sym_alerts or sym_trades:
                hits += 1
                al_str = ", ".join(f"{a.timestamp.split(' ')[1]} ({a.direction}, Score {sc:.1f})" for sc, a in sym_alerts)
                tr_str = ", ".join(f"BOUGHT @ ₹{t['buy_price']:.2f} -> ₹{t['exit_price']:.2f} ({t['reason']}, ₹{t['pnl']:+,.2f})" for t in sym_trades) or "Not executed (slot/breadth)"
                print(f"  {d} | Signals: {al_str} | Execution: {tr_str}")
        if hits == 0:
            print(f"  No Combo A signals or trades found for {symbol_filter} in cached sessions.")
        return

    run_all = any(a.lower() == "all" for a in filtered_args)
    cli_dates = [a for a in filtered_args if a.lower() != "all"]
    cutoff_date = cli_dates[0] if cli_dates else END_DATE

    if cutoff_date:
        all_dates = [d for d in all_dates if d <= cutoff_date]
        if not all_dates:
            print(f"[-] No cached bars found on or before {cutoff_date}.")
            return

    if run_all and len(all_dates) >= 2:
        results = []
        cum_net = 0.0
        settled_eq = BASE_CAPITAL
        pending_t1_gain = 0.0
        for d in all_dates[1:]:
            day_eq = settled_eq if COMPOUND_EQUITY else BASE_CAPITAL
            r = run_session(d, d == all_dates[-1], day_eq)
            if r is None:
                continue
            est_fee = r["fees"]
            net_d = r["pnl"] - est_fee
            cum_net += net_d
            r["net_d"] = net_d
            r["cum_net"] = cum_net
            results.append(r)
            if COMPOUND_EQUITY:
                settled_eq = max(settled_eq + pending_t1_gain, 25000.0)
                if net_d >= 0.0:
                    pending_t1_gain = net_d
                else:
                    settled_eq = max(settled_eq + net_d, 25000.0)
                    pending_t1_gain = 0.0

        print(f"[*] Included {len(results)} of {len(all_dates)-1} sessions")
        if not results:
            return
        mode_hdr = f"T+1 CNC COMPOUNDED (START ₹{BASE_CAPITAL:,.0f} -> END ₹{BASE_CAPITAL + cum_net:,.0f})" if COMPOUND_EQUITY else f"FIXED ₹{BASE_CAPITAL:,.0f} CAPITAL"
        print("\n" + "=" * 136)
        print(f"  MULTI-DAY SUMMARY ({all_dates[1]} to {all_dates[-1]} | {mode_hdr} | 99.5% SLOT | -{DAILY_LOSS_PCT:.1f}% HALT)")
        print("=" * 136)
        print(f"{'Date':<12} {'Trades':>6} {'Turnover':>13} {'Gross P&L':>12} {'Net P&L':>12} {'NetRet%':>8} {'CumNet P&L':>13}  Symbols")
        print("-" * 136)
        tot_inv = tot_gross = tot_net = tot_fees_all = 0.0
        for r in results:
            ret = (r["net_d"] / BASE_CAPITAL * 100.0) if BASE_CAPITAL > 0 else 0.0
            syms = ", ".join(f"{t['symbol']} ({t['reason']})" for t in r["trades"]) or "None"
            print(
                f"{r['date']:<12} {len(r['trades']):>6} ₹{r['invested']:>11,.0f} "
                f"₹{r['pnl']:>+10,.2f} ₹{r['net_d']:>+10,.2f} {ret:>+7.2f}% ₹{r['cum_net']:>+11,.2f}  {syms}"
            )
            tot_inv += r["invested"]
            tot_fees_all += r["fees"]
            tot_gross += r["pnl"]
            tot_net += r["net_d"]
        tot_ret = (tot_net / BASE_CAPITAL * 100.0) if BASE_CAPITAL > 0 else 0.0
        print("-" * 136)
        print(
            f"[*] TURNOVER: ₹{tot_inv:,.2f} | GROSS: ₹{tot_gross:+,.2f} "
            f"| ESTIMATED ORDER COSTS: -₹{tot_fees_all:,.2f} "
            f"| NET TAKE-HOME PROFIT: ₹{tot_net:+,.2f} ({tot_ret:+.2f}% on ₹{BASE_CAPITAL:,.0f} capital)"
        )
        print("=" * 136)
    else:
        if len(all_dates) < 2:
            raise SystemExit("A prior session is required.")
        run_session(all_dates[-1], True)


def sync_yahoo_to_cache(cache_path: str = "hdfc_history_cache.pkl", target_days: list[str] | None = None) -> None:
    """Gap-fill missing 1m bars from Yahoo Finance into hdfc_history_cache.pkl without overwriting live WS bars."""
    import math
    import os
    import pickle
    import shutil
    import time
    from collections import defaultdict
    from datetime import date, datetime, timedelta, timezone
    from pathlib import Path

    import pandas as pd
    import yfinance as yf

    cp = Path(cache_path)
    if not cp.exists():
        raise SystemExit(f"Cache file not found: {cp}")

    size_bytes = cp.stat().st_size
    free_bytes = shutil.disk_usage(cp.parent if str(cp.parent) else ".").free
    if free_bytes < size_bytes * 1.25:
        raise SystemExit(
            f"Need ~{size_bytes * 1.25 / 1e9:.2f} GB free disk for atomic write; "
            f"have {free_bytes / 1e9:.2f} GB."
        )

    now_ist = datetime.now(timezone(timedelta(hours=5, minutes=30)))
    today_str = now_ist.date().isoformat()
    now_hm = now_ist.strftime("%H:%M")
    cutoff = (now_ist.date() - timedelta(days=29)).isoformat()

    print(f"[*] Loading {cp} ({size_bytes / (1024 ** 2):,.1f} MB)...")
    with cp.open("rb") as f:
        cache = pickle.load(f)

    symbols = sorted(cache.keys())
    rank = {"HDFC_INVESTRIGHT_WS": 3, "LEGACY": 2, "YAHOO_RESEARCH": 1, "YAHOO_BACKFILL": 0}
    dedup_fixed = 0
    for sym in symbols:
        bars = cache[sym]
        best = {}
        prev_ts = ""
        need_clean = False
        for b in bars:
            ts = str(b.get("timestamp", ""))
            if not ts:
                need_clean = True
                continue
            if ts < prev_ts:
                need_clean = True
            prev_ts = ts
            if ts in best:
                need_clean = True
                if rank.get(b.get("source") or "LEGACY", 0) > rank.get(best[ts].get("source") or "LEGACY", 0):
                    best[ts] = b
            else:
                best[ts] = b
        if need_clean:
            cache[sym] = [best[k] for k in sorted(best.keys())]
            dedup_fixed += 1

    ws_before = sum(1 for s in symbols for b in cache[s] if b.get("source") == "HDFC_INVESTRIGHT_WS")
    bars_before = sum(len(cache[s]) for s in symbols)

    def scan_coverage(store):
        stats = defaultdict(dict)
        for s in symbols:
            for b in store.get(s, ()):
                ts = str(b.get("timestamp", ""))
                if len(ts) < 16 or " " not in ts:
                    continue
                d, hm = ts[:10], ts[11:16]
                if not ("09:15" <= hm <= "15:29"):
                    continue
                idx = (int(hm[:2]) - 9) * 60 + (int(hm[3:5]) - 15)
                rec = stats[d].get(s)
                if rec is None:
                    rec = [0, 0, 0, [None] * 30]
                    stats[d][s] = rec
                rec[0] += 1
                if idx == 1:
                    rec[1] = 1
                elif idx == 374:
                    rec[2] = 1
                if idx >= 345:
                    rec[3][idx - 345] = float(b.get("volume", 0) or 0)
        summary = {}
        for d, smap in stats.items():
            ns = len(smap)
            c16 = sum(r[1] for r in smap.values())
            c29 = sum(r[2] for r in smap.values())
            l30 = sum(1 for r in smap.values() if all(x is not None for x in r[3]) and sum(r[3]) > 0)
            med = int(pd.Series([r[0] for r in smap.values()]).median()) if ns else 0
            counts = {s: smap[s][0] for s in symbols if s in smap}
            summary[d] = (ns, c16, c29, l30, med, counts)
        return summary

    before = scan_coverage(cache)
    if target_days:
        targets = sorted(set(target_days))
    else:
        targets = []
        for d in sorted(before.keys()):
            if d < cutoff:
                continue
            ns, c16, c29, l30, med, _ = before[d]
            if ns < len(symbols) - 5 or c16 < 720 or c29 < 720 or l30 < 720 or med < 365:
                targets.append(d)
        if now_ist.weekday() < 5 and now_hm >= "09:16" and today_str not in targets:
            targets.append(today_str)
        targets.sort()

    if today_str in targets and now_hm < "15:45":
        print("[!] Note: Yahoo NSE 1m bars lag ~15 min; run after 15:45 IST for final 15:29 bars.")

    print(f"[*] Yahoo pull targets ({len(targets)}): {targets}")
    if dedup_fixed:
        print(f"[*] Cleaned duplicate/unsorted timestamps on {dedup_fixed} symbol(s).")

    def fetch_day(day_str: str, req_syms: list[str]) -> dict[str, list[dict]]:
        end_str = (date.fromisoformat(day_str) + timedelta(days=1)).isoformat()
        out_map = {}
        failed = []
        batch_size = 40
        t0 = time.perf_counter()
        for i in range(0, len(req_syms), batch_size):
            batch = req_syms[i : i + batch_size]
            tickers = [f"{s}.NS" for s in batch]
            try:
                df = yf.download(
                    tickers,
                    start=day_str,
                    end=end_str,
                    interval="1m",
                    auto_adjust=False,
                    group_by="ticker",
                    threads=True,
                    progress=False,
                )
            except Exception as exc:
                print(f"    [!] {day_str} batch {i // batch_size + 1} error: {exc}")
                failed.extend(batch)
                continue
            if df is None or df.empty:
                failed.extend(batch)
                continue

            is_multi = isinstance(df.columns, pd.MultiIndex)
            lvl0 = set(df.columns.get_level_values(0)) if is_multi else set()
            for sym in batch:
                tkr = f"{sym}.NS"
                if is_multi:
                    if tkr not in lvl0:
                        failed.append(sym)
                        continue
                    sub = df[tkr]
                else:
                    if len(batch) != 1:
                        continue
                    sub = df
                if sub.empty or not {"Open", "High", "Low", "Close"}.issubset(sub.columns):
                    failed.append(sym)
                    continue
                idx = sub.index
                if getattr(idx, "tz", None) is not None:
                    idx = idx.tz_convert("Asia/Kolkata").tz_localize(None)
                opens = sub["Open"].to_numpy()
                highs = sub["High"].to_numpy()
                lows = sub["Low"].to_numpy()
                closes = sub["Close"].to_numpy()
                vols = sub["Volume"].to_numpy() if "Volume" in sub.columns else [0] * len(sub)
                rows = []
                for ts, o, h, l, c, v in zip(idx, opens, highs, lows, closes, vols):
                    ds = ts.strftime("%Y-%m-%d")
                    hm = ts.strftime("%H:%M")
                    if ds != day_str or not ("09:15" <= hm <= "15:29"):
                        continue
                    if any(pd.isna(x) or not math.isfinite(float(x)) or float(x) <= 0 for x in (o, h, l, c)):
                        continue
                    of, hf, lf, cf = round(float(o), 2), round(float(h), 2), round(float(l), 2), round(float(c), 2)
                    vals = (of, hf, lf, cf)
                    hf, lf = max(vals), min(vals)
                    vf = 0 if (pd.isna(v) or not math.isfinite(float(v))) else max(int(round(float(v))), 0)
                    if ds == today_str and now_hm < "15:45" and vf == 0 and of == hf == lf == cf:
                        continue
                    rows.append({
                        "timestamp": f"{ds} {hm}:00",
                        "open": of, "high": hf, "low": lf, "close": cf,
                        "volume": vf, "source": "YAHOO_BACKFILL",
                    })
                if rows:
                    out_map[sym] = rows
                else:
                    failed.append(sym)
            if len(req_syms) > batch_size:
                time.sleep(0.35)
        print(
            f"    {day_str}: fetched {len(out_map)}/{len(req_syms)} syms "
            f"in {time.perf_counter() - t0:.1f}s (no-data/err: {len(failed)})",
            flush=True,
        )
        if failed and len(failed) <= 15:
            print(f"    missing/err syms: {sorted(set(failed))}")
        return out_map

    existing_ts = {s: {str(b["timestamp"]) for b in cache[s]} for s in symbols}
    touched = set()
    total_added = 0

    for d in targets:
        if d < cutoff:
            print(f"[!] Skipping {d}: older than Yahoo ~30-day 1m window (cutoff {cutoff}).")
            continue
        counts = before.get(d, (0, 0, 0, 0, 0, {}))[5]
        need_syms = [s for s in symbols if counts.get(s, 0) < 375]
        if not need_syms:
            print(f"[*] {d}: already 375/375 for all {len(symbols)} symbols.")
            continue
        print(f"[*] Syncing {d} ({len(need_syms)} symbols below 375 bars)...")
        fetched = fetch_day(d, need_syms)
        day_added = 0
        day_syms = 0
        for sym, new_bars in fetched.items():
            seen = existing_ts[sym]
            to_add = []
            for b in new_bars:
                ts = b["timestamp"]
                if ts not in seen:
                    to_add.append(b)
                    seen.add(ts)
            if to_add:
                cache[sym].extend(to_add)
                touched.add(sym)
                day_added += len(to_add)
                day_syms += 1
        total_added += day_added
        print(f"    [+] Added {day_added:,} missing bars across {day_syms} symbols for {d}")

    for sym in touched:
        cache[sym].sort(key=lambda b: str(b.get("timestamp", "")))

    ws_after = sum(1 for s in symbols for b in cache[s] if b.get("source") == "HDFC_INVESTRIGHT_WS")
    bars_after = sum(len(cache[s]) for s in symbols)
    assert ws_after == ws_before, f"HDFC_INVESTRIGHT_WS count changed: {ws_before} -> {ws_after}"
    assert bars_after == bars_before + total_added, f"Unexpected bar count: {bars_before}+{total_added} != {bars_after}"

    if total_added == 0 and dedup_fixed == 0:
        print("[+] Cache already clean and up to date; no rewrite needed.\n")
        return

    after = scan_coverage(cache)
    print("\n=== Cache Coverage Before -> After ===")
    for d in targets:
        if d < cutoff:
            continue
        b_ns, b16, b29, bl30, bmed, _ = before.get(d, (0, 0, 0, 0, 0, {}))
        if d not in after:
            print(f"  {d}: no data (holiday/unavailable)")
            continue
        a_ns, a16, a29, al30, amed, _ = after[d]
        print(f"  {d}: syms {b_ns}->{a_ns} | 09:16 {b16}->{a16} | 15:29 {b29}->{a29} | last30 {bl30}->{al30} | med {bmed}->{amed}")

    tmp_path = cp.with_suffix(".pkl.tmp")
    print(f"[*] Writing {cp} atomically (WS intact: {ws_after:,}, +{total_added:,} bars)...")
    try:
        with tmp_path.open("wb") as f:
            pickle.dump(cache, f, protocol=pickle.HIGHEST_PROTOCOL)
        os.replace(tmp_path, cp)
        print(f"[+] Saved {cp} ({cp.stat().st_size / (1024 ** 2):,.1f} MB)\n")
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


if __name__ == "__main__":
    import sys as _sys
    if len(_sys.argv) >= 2 and _sys.argv[1].lower() in ("pull", "sync", "--pull"):
        _days = [a for a in _sys.argv[2:] if len(a) == 10 and a[4] == "-" and a[7] == "-"]
        sync_yahoo_to_cache(target_days=_days or None)
        _sys.argv = [_sys.argv[0], "all"]

    main()
