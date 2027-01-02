import csv
import json
from dataclasses import dataclass, asdict
from datetime import datetime
from pathlib import Path
from typing import Optional, Dict
from config import now_ist

FULL_CONFIRMATION_SCALE = True      # P2: deploy full 1.0x slot on wide-bar confirmations (fixed 1L)

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_TRADES_LOG = BASE_DIR / "paper_trades.csv"
DEFAULT_STATE_FILE = BASE_DIR / "paper_state.json"
TRADES_LOG_FILE = DEFAULT_TRADES_LOG

TARGET_PCT = 7.5  # Retained for compatibility imports

CSV_HEADER = [
    "symbol", "entry_time", "exit_time", "entry_price", "exit_price",
    "highest_price", "quantity_sold", "remaining_quantity", "rvol",
    "trade_pnl", "trade_pnl_pct", "action_reason", "costs",
]


@dataclass
class CostModel:
    brokerage_flat: float = 20.0
    brokerage_pct: Optional[float] = 0.03
    stt_sell_pct: float = 0.025
    exch_pct: float = 0.00297
    sebi_pct: float = 0.0001
    stamp_buy_pct: float = 0.003
    gst_pct: float = 18.0
    slippage_bps: float = 5.0

    def order_cost(self, side: str, turnover: float) -> float:
        brokerage = (self.brokerage_flat if self.brokerage_pct is None else
                     min(self.brokerage_flat, turnover * self.brokerage_pct / 100.0))
        exch = turnover * self.exch_pct / 100.0
        sebi = turnover * self.sebi_pct / 100.0
        gst = (brokerage + exch + sebi) * self.gst_pct / 100.0
        stt = turnover * self.stt_sell_pct / 100.0 if side == "SELL" else 0.0
        stamp = turnover * self.stamp_buy_pct / 100.0 if side == "BUY" else 0.0
        return brokerage + exch + sebi + gst + stt + stamp


# Paper assumptions only. Both the entry and the exit incur a fixed order fee.
PAPER_COSTS = CostModel(brokerage_flat=20.0, brokerage_pct=None)
RECOVERY_BREADTH = 0.35
PROFIT_BREADTH = 0.50
PROFIT_PROTECTION_FRACTION = 0.005
STALL_PEAK_FRACTION = 0.005


def simulated_fees(entry, exit_price, qty):
    return PAPER_COSTS.order_cost("BUY", entry * qty) + PAPER_COSTS.order_cost("SELL", exit_price * qty)


def profit_allows_entry(realized_net, capital, breadth):
    """Require broad participation for another entry once net gains reach 0.5%."""
    return (realized_net < capital * PROFIT_PROTECTION_FRACTION
            or (breadth is not None and PROFIT_BREADTH <= breadth <= 1.0))


def recovery_allows_entry(stop_count, breadth):
    """After a hard stop, wait for broad enough participation before buying again."""
    return not stop_count or (breadth is not None and RECOVERY_BREADTH <= breadth <= 1.0)


@dataclass
class PaperPosition:
    symbol: str
    entry_time: str
    entry_price: float
    initial_quantity: int
    remaining_quantity: int
    initial_stop_loss: float
    current_stop_loss: float
    highest_price: float
    trail_pct: float
    rvol: float
    realized_pnl: float = 0.0
    last_price: float = 0.0
    entry_cost_remaining: float = 0.0
    tier1_taken: bool = False
    tier2_taken: bool = False
    tier1_qty: int = 0
    avg_bar_range: float = 0.0
    stop_loss_pct: float = 1.5
    trail_drop_pct: float = 2.0
    bars_held: int = 0
    is_early_gap: bool = False
    is_pm_wash: bool = False
    is_short: bool = False
    trough_price: float = 0.0
    is_exc: bool = False
    is_htf: bool = False
    decay_roi_1_bars: int = 60


def _day(ts: str) -> str:
    return ts[:10] if ts and len(ts) >= 10 else now_ist().strftime("%Y-%m-%d")


def first_top_budget(slot: float, direction: str, prior_entries: int) -> float:
    """Return first-trade TOP breakout budget (currently 1.0x slot)."""
    return slot * 1.0 if prior_entries == 0 and direction == "TOP GAINER SURGE" else slot


def stalled_breakout_floor(entry: float, peak: float, held_minutes: int, *,
                           peak_fraction: float = STALL_PEAK_FRACTION) -> float:
    """Supplement the existing, stronger 2% peak locks for TOP and VOL only."""
    if held_minutes >= 60 and entry > 0 and entry * (1 + peak_fraction) <= peak < entry * 1.015:
        return entry * 1.0035
    return 0.0


class PaperTrader:
    def __init__(
        self,
        initial_capital: float = 100000.0,
        risk_per_trade_pct: float = 1.0,
        trail_pct: float = 1.2,
        max_open_positions: int = 1,
        max_alloc_pct: float = 100.0,
        daily_loss_limit_pct: float = 1.5,
        max_stopouts_per_symbol_per_day: int = 1,
        max_initial_sl_pct: float = 2.0,
        slot_amount: float = 100000.0,
        max_trades_per_day: int = 3,
        max_sl_per_day: int = 2,
        max_daily_loss_inr: float = 2000.0,
        daily_loss_pct: float = 2.0,
        compound_equity: bool = False,
        deployable_pct: float = 0.995,
        unthrottled_slot: bool = True,
        recycle_intraday_profit: bool = False,
        daily_profit_lock_inr: float = 0.0,
        per_trade_tp_pct: float = 7.5,
        stop_loss_pct: float = 1.5,
        breakeven_activate_pct: float = 2.0,
        trail_activate_pct: float = 4.0,
        trail_drop_pct: float = 1.2,
        progressive_trail_activate_pct: float = 6.0,
        progressive_trail_drop_pct: float = 1.2,
        time_stop_minutes: int = 0,
        time_stop_min_peak_pct: float = 0.5,
        atr_sl_mult: float = 1.5,
        atr_sl_min_pct: float = 0.9,
        atr_sl_max_pct: float = 2.0,
        atr_trail_mult: float = 1.2,
        atr_trail_min_pct: float = 2.0,
        atr_trail_max_pct: float = 2.5,
        decay_roi_1_bars: int = 60,
        decay_roi_1_fade_bars: int = 30,
        decay_roi_1_fade_slope: float = -0.02,
        decay_roi_1_peak_pct: float = 1.5,
        decay_roi_1_lock_pct: float = 0.8,
        decay_roi_1_peak_frac: float = 0.75,
        decay_roi_2_bars: int = 0,
        decay_roi_2_peak_pct: float = 1.2,
        decay_roi_2_lock_pct: float = 0.5,
        doa_stall_minutes: int = 0,
        doa_stall_min_peak_pct: float = 0.25,
        tier1_be_activate_pct: float = 0.0,
        tier1_be_lock_pct: float = 0.15,
        giveback_guard_pct: float = 2.0,
        weak_breadth_exc_enabled: bool = True,
        weak_breadth_exc_min_cushion_pct: float = 1.5,
        weak_breadth_exc_min_breadth: float = 0.35,
        weak_breadth_exc_slot_mult: float = 1.0,
        cost_model: Optional[CostModel] = CostModel(),
        log_file: Optional[Path] = None,
        state_file: Optional[Path] = None,
    ):
        self.capital = initial_capital
        self.risk_per_trade_pct = risk_per_trade_pct
        self.trail_pct = trail_drop_pct if trail_drop_pct is not None else trail_pct
        self.max_open_positions = max_open_positions
        self.max_alloc_pct = max_alloc_pct
        self.daily_loss_limit_pct = daily_loss_limit_pct
        self.max_stopouts_per_symbol_per_day = max_stopouts_per_symbol_per_day
        self.max_initial_sl_pct = max_initial_sl_pct

        self.base_capital = float(initial_capital)
        self.daily_loss_pct = float(daily_loss_pct)
        self.compound_equity = bool(compound_equity)
        self.deployable_pct = float(deployable_pct)
        self.unthrottled_slot = bool(unthrottled_slot)
        self.recycle_intraday_profit = bool(recycle_intraday_profit)
        self.slot_amount = round(float(initial_capital) * self.deployable_pct, 2) if self.compound_equity else float(slot_amount)
        self.max_trades_per_day = int(max_trades_per_day)
        self.max_daily_loss_inr = round(float(initial_capital) * (self.daily_loss_pct / 100.0), 2) if self.compound_equity else abs(float(max_daily_loss_inr))
        self.daily_profit_lock_inr = abs(float(daily_profit_lock_inr))
        self.per_trade_tp_pct = float(per_trade_tp_pct)
        self.stop_loss_pct = float(stop_loss_pct)
        self.breakeven_activate_pct = float(breakeven_activate_pct)
        self.trail_activate_pct = float(trail_activate_pct)
        self.trail_drop_pct = float(trail_drop_pct)
        self.progressive_trail_activate_pct = float(progressive_trail_activate_pct)
        self.progressive_trail_drop_pct = float(progressive_trail_drop_pct)
        self.time_stop_minutes = int(time_stop_minutes)
        self.time_stop_min_peak_pct = float(time_stop_min_peak_pct)

        self.atr_sl_mult = float(atr_sl_mult)
        self.atr_sl_min_pct = float(atr_sl_min_pct)
        self.atr_sl_max_pct = float(atr_sl_max_pct)
        self.atr_trail_mult = float(atr_trail_mult)
        self.atr_trail_min_pct = float(atr_trail_min_pct)
        self.atr_trail_max_pct = float(atr_trail_max_pct)

        self.decay_roi_1_bars = int(decay_roi_1_bars)
        self.decay_roi_1_fade_bars = int(decay_roi_1_fade_bars)
        self.decay_roi_1_fade_slope = float(decay_roi_1_fade_slope)
        self.decay_roi_1_peak_pct = float(decay_roi_1_peak_pct)
        self.decay_roi_1_lock_pct = float(decay_roi_1_lock_pct)
        self.decay_roi_1_peak_frac = float(decay_roi_1_peak_frac)
        self.decay_roi_2_bars = int(decay_roi_2_bars)
        self.decay_roi_2_peak_pct = float(decay_roi_2_peak_pct)
        self.decay_roi_2_lock_pct = float(decay_roi_2_lock_pct)

        self.doa_stall_minutes = int(doa_stall_minutes)
        self.doa_stall_min_peak_pct = float(doa_stall_min_peak_pct)
        self.tier1_be_activate_pct = float(tier1_be_activate_pct)
        self.tier1_be_lock_pct = float(tier1_be_lock_pct)
        self.giveback_guard_pct = abs(float(giveback_guard_pct))
        self.giveback_guard_inr = round(self.base_capital * (self.giveback_guard_pct / 100.0), 2)
        self.weak_breadth_exc_enabled = bool(weak_breadth_exc_enabled)
        self.weak_breadth_exc_min_cushion_pct = abs(float(weak_breadth_exc_min_cushion_pct))
        self.weak_breadth_exc_min_breadth = float(weak_breadth_exc_min_breadth)
        self.weak_breadth_exc_slot_mult = float(weak_breadth_exc_slot_mult)
        self.weak_breadth_exc_cushion_inr = round(self.base_capital * (self.weak_breadth_exc_min_cushion_pct / 100.0), 2)

        self.cost_model = cost_model
        self.log_file = Path(log_file) if log_file else DEFAULT_TRADES_LOG
        self.state_file = Path(state_file) if state_file else None

        self.open_positions: Dict[str, PaperPosition] = {}
        self.day_pnl: Dict[str, float] = {}
        self.day_net_pnl: Dict[str, float] = {}
        self.day_trades: Dict[str, int] = {}
        self.stopouts: Dict[str, int] = {}
        self.total_costs = 0.0
        self.closed_trades: list = []

        self.current_day = now_ist().strftime("%Y-%m-%d")
        self.trades_today = 0
        self.short_trades_today = 0
        self.htf_trades_today = 0
        self.max_sl_per_day = int(max_sl_per_day)
        self.sl_today = 0
        self.day_sl = {}
        self.day_shorts = {}
        self.day_htf = {}
        self.day_traded_syms = {}
        self.traded_syms_today = set()
        self.max_short_trades_per_day = 2
        self.realized_pnl_today = 0.0
        self.realized_net_today = 0.0
        self.halted_for_day = False

        self._init_csv()
        self._load_state()

        # Purge any leftover positions from prior trading dates
        today_prefix = self.current_day
        for _sym in list(self.open_positions.keys()):
            _pos = self.open_positions[_sym]
            _et = str(getattr(_pos, "entry_time", ""))
            if _et and not _et.startswith(today_prefix):
                del self.open_positions[_sym]

    def _sync_compounded_limits(self):
        if self.compound_equity:
            self.slot_amount = round(self.capital * self.deployable_pct, 2)
            self.max_daily_loss_inr = round(self.capital * (self.daily_loss_pct / 100.0), 2)

    def _roll_day(self, day_str: str):
        if day_str and day_str != self.current_day:
            self.current_day = day_str
            self._sync_compounded_limits()
            self.trades_today = self.day_trades.get(day_str, 0)
            self.short_trades_today = self.day_shorts.get(day_str, 0)
            self.htf_trades_today = self.day_htf.get(day_str, 0)
            self.sl_today = self.day_sl.get(day_str, 0)
            self.traded_syms_today = set(self.day_traded_syms.get(day_str, []))
            self.realized_pnl_today = self.day_pnl.get(day_str, 0.0)
            self.realized_net_today = self.day_net_pnl.get(day_str, 0.0)
            min_rem = self.max_daily_loss_inr * 0.30
            self.halted_for_day = (
                (self.max_daily_loss_inr + self.realized_pnl_today) < min_rem
                or self.sl_today >= self.max_sl_per_day
                or (self.daily_profit_lock_inr > 0 and self.realized_pnl_today >= self.daily_profit_lock_inr - 1.0)
            )

    def _init_csv(self):
        if self.log_file.exists():
            try:
                with open(self.log_file, "r", newline="", encoding="utf-8") as f:
                    header = next(csv.reader(f), [])
            except Exception:
                header = []
            if header == CSV_HEADER:
                return
            if header:
                stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                legacy = self.log_file.with_name(f"{self.log_file.stem}_legacy_{stamp}.csv")
                self.log_file.rename(legacy)
        with open(self.log_file, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(CSV_HEADER)

    def _save_state(self):
        if not self.state_file:
            return
        data = {
            "capital": self.capital,
            "current_day": self.current_day,
            "day_pnl": self.day_pnl,
            "day_net_pnl": self.day_net_pnl,
            "halted": self.halted_for_day,
            "day_trades": self.day_trades,
            "day_sl": self.day_sl,
            "day_shorts": self.day_shorts,
            "day_htf": self.day_htf,
            "day_traded_syms": self.day_traded_syms,
            "stopouts": self.stopouts,
            "positions": {s: asdict(p) for s, p in self.open_positions.items()},
        }
        tmp = self.state_file.with_suffix(".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f)
        tmp.replace(self.state_file)

    def _load_state(self):
        if not self.state_file or not self.state_file.exists():
            return
        try:
            with open(self.state_file, "r", encoding="utf-8") as f:
                data = json.load(f)
            self.capital = float(data.get("capital", self.capital))
            self.day_pnl = data.get("day_pnl", {})
            self.day_net_pnl = data.get("day_net_pnl", {})
            self.day_trades = data.get("day_trades", {})
            self.day_sl = data.get("day_sl", {})
            self.day_shorts = data.get("day_shorts", {})
            self.day_htf = data.get("day_htf", {})
            self.day_traded_syms = data.get("day_traded_syms", {})
            self.stopouts = data.get("stopouts", {})
            self.open_positions = {
                s: PaperPosition(**p) for s, p in data.get("positions", {}).items()
            }
            today_str = now_ist().strftime("%Y-%m-%d")
            self.current_day = today_str
            self._sync_compounded_limits()
            self.trades_today = int(self.day_trades.get(today_str, 0))
            self.short_trades_today = int(self.day_shorts.get(today_str, 0))
            self.htf_trades_today = int(self.day_htf.get(today_str, 0))
            self.sl_today = int(self.day_sl.get(today_str, 0))
            self.traded_syms_today = set(self.day_traded_syms.get(today_str, []))
            self.realized_pnl_today = float(self.day_pnl.get(today_str, 0.0))
            self.realized_net_today = float(self.day_net_pnl.get(today_str, 0.0))
            self.halted_for_day = (data.get("current_day") == today_str and data.get("halted", False)) or (
                (self.max_daily_loss_inr + self.realized_pnl_today) < (self.max_daily_loss_inr * 0.30)
                or self.sl_today >= self.max_sl_per_day
                or (self.daily_profit_lock_inr > 0 and self.realized_pnl_today >= self.daily_profit_lock_inr - 1.0)
            )
        except Exception as exc:
            raise RuntimeError(f"Unable to restore paper state from {self.state_file}") from exc

    def _slip(self) -> float:
        return (self.cost_model.slippage_bps / 10000.0) if self.cost_model else 0.0

    def _exposure(self) -> float:
        return sum(p.remaining_quantity * p.entry_price for p in self.open_positions.values())

    def can_open_new_trade(self) -> tuple[bool, str]:
        if self.daily_profit_lock_inr and self.realized_pnl_today >= self.daily_profit_lock_inr - 1.0:
            self.halted_for_day = True
            return False, f"Daily profit target reached (Realized P&L: ₹{self.realized_pnl_today:+,.2f} >= +₹{self.daily_profit_lock_inr:,.0f})"
        if self.sl_today >= self.max_sl_per_day:
            self.halted_for_day = True
            return False, f"2-Strike SL halt reached ({self.sl_today}/{self.max_sl_per_day} stop-losses)"
        if self.halted_for_day or (self.max_daily_loss_inr + self.realized_pnl_today) < (self.max_daily_loss_inr * 0.30):
            self.halted_for_day = True
            return False, f"Daily loss limit reached (Realized P&L: ₹{self.realized_pnl_today:+,.2f}, Cap: -₹{self.max_daily_loss_inr:,.0f})"
        if self.trades_today >= self.max_trades_per_day:
            return False, f"Daily trade cap reached ({self.trades_today}/{self.max_trades_per_day})"
        if len(self.open_positions) >= self.max_open_positions:
            return False, f"Active slot busy ({len(self.open_positions)}/{self.max_open_positions})"
        return True, "OK"

    def is_cushioned_weak_breadth(self, breadth_ratio: float, breadth_tot: int = 1) -> bool:
        if not self.weak_breadth_exc_enabled or breadth_tot <= 0:
            return False
        return (
            self.trades_today > 0
            and self.sl_today == 0
            and self.realized_net_today >= self.weak_breadth_exc_cushion_inr
            and (self.weak_breadth_exc_min_breadth <= breadth_ratio < 0.50)
        )

    def _entry_budget(self, alert, slot: float) -> float:
        return slot

    def evaluate_entry(self, alert, fill_price: Optional[float] = None,
                       fill_time: Optional[str] = None, is_exc: bool = False) -> Optional[PaperPosition]:
        if FULL_CONFIRMATION_SCALE and getattr(alert, 'confirmation_scale', 0.0) > 0:
            alert.confirmation_scale = 1.0
        symbol = alert.symbol
        if symbol in self.open_positions or symbol in self.traded_syms_today:
            return None

        entry_time = fill_time or alert.timestamp
        self._roll_day(_day(entry_time))

        allowed, reason = self.can_open_new_trade()
        if not allowed:
            print(f"  --> [SKIPPED {symbol}: {reason}]")
            return None

        ref_price = fill_price if fill_price and fill_price > 0 else alert.current_price
        if ref_price <= 0:
            return None
        is_early_gap = bool(getattr(alert, "is_early_gap", False))
        is_pm_wash = bool(getattr(alert, "is_pm_wash", False))
        is_htf = bool(getattr(alert, "is_htf", False) or getattr(alert, "direction", "") == "HIGH TIGHT FLAG")
        is_short = bool(getattr(alert, "is_short_orl", False))
        is_exc_eff = bool(is_exc or getattr(alert, "is_exc", False))
        if is_short and self.short_trades_today >= self.max_short_trades_per_day:
            print(f"  --> [SKIPPED {symbol}: Max {self.max_short_trades_per_day} shorts/day reached]")
            return None
        entry_price = round(ref_price * ((1.0 - self._slip()) if is_short else (1.0 + self._slip())), 2)

        atr_pct = getattr(alert, "atr_pct", None)
        if is_early_gap:
            pos_sl_pct = float(getattr(alert, 'early_sl_pct', 0.75) or 0.75)
            pos_tr_drop = 0.65
        elif is_short:
            pos_sl_pct = min(max(1.2 * (atr_pct if atr_pct and atr_pct > 0 else 1.0), 0.85), 1.25)
            pos_tr_drop = 1.0
        elif is_pm_wash:
            pos_sl_pct = min(max(1.3 * (atr_pct if atr_pct and atr_pct > 0 else 1.0), 0.85), 1.5)
            pos_tr_drop = 1.2
        elif is_htf:
            pos_sl_pct = float(getattr(alert, "htf_sl_pct", 1.50) or 1.50)
            pos_tr_drop = float(getattr(alert, "htf_trail_drop_pct", 2.5) or 2.5)
        elif atr_pct and atr_pct > 0 and self.atr_sl_mult:
            pos_sl_pct = min(max(self.atr_sl_mult * atr_pct, self.atr_sl_min_pct), self.atr_sl_max_pct)
            pos_tr_drop = min(max(self.atr_trail_mult * atr_pct, self.atr_trail_min_pct), self.atr_trail_max_pct)
        else:
            pos_sl_pct = self.stop_loss_pct
            pos_tr_drop = self.trail_drop_pct

        stop_loss = round(entry_price * ((1.0 + pos_sl_pct / 100.0) if is_short else (1.0 - pos_sl_pct / 100.0)), 2)

        recycled_bonus = max(self.realized_pnl_today, 0.0) if self.recycle_intraday_profit else 0.0
        if self.unthrottled_slot and self.realized_pnl_today >= 0.0:
            eff_slot_amount = self.slot_amount + recycled_bonus
        else:
            rem_room = max((self.max_daily_loss_inr + self.realized_pnl_today) - (self.capital * 0.0006), 0.0)
            eff_slot_amount = min(self.slot_amount, rem_room / (pos_sl_pct / 100.0)) if pos_sl_pct > 0 else self.slot_amount
        if is_exc_eff:
            eff_slot_amount = eff_slot_amount * self.weak_breadth_exc_slot_mult
        if is_htf and pos_sl_pct > 0:
            htf_risk = float(getattr(alert, "htf_risk_inr", 1200.0) or 1200.0)
            eff_slot_amount = min(eff_slot_amount, htf_risk / (pos_sl_pct / 100.0))
        eq_ceiling = (self.capital if self.compound_equity else self.base_capital) + recycled_bonus
        alloc_cap = min(
            self._entry_budget(alert, eff_slot_amount),
            eq_ceiling * (self.max_alloc_pct / 100.0),
            max(eq_ceiling - self._exposure(), 0.0),
        )
        quantity = int(alloc_cap // entry_price) if entry_price > 0 else 0
        if quantity < 1:
            return None

        entry_cost = (self.cost_model.order_cost("SELL" if is_short else "BUY", entry_price * quantity)
                      if self.cost_model else 0.0)
        self.total_costs += entry_cost
        self.trades_today += 1
        if is_short:
            self.short_trades_today += 1
            self.day_shorts[self.current_day] = self.short_trades_today
        if is_htf:
            self.htf_trades_today += 1
            self.day_htf[self.current_day] = self.htf_trades_today
        self.traded_syms_today.add(symbol)
        self.day_traded_syms[self.current_day] = sorted(self.traded_syms_today)
        self.day_trades[self.current_day] = self.trades_today

        _b_slope15 = float(getattr(alert, "breadth_slope15", 0.0) or 0.0)
        pos_decay_1_bars = (
            self.decay_roi_1_fade_bars
            if (self.decay_roi_1_fade_bars and _b_slope15 < self.decay_roi_1_fade_slope)
            else self.decay_roi_1_bars
        )
        pos = PaperPosition(
            symbol=symbol,
            entry_time=entry_time,
            entry_price=entry_price,
            initial_quantity=quantity,
            remaining_quantity=quantity,
            initial_stop_loss=stop_loss,
            current_stop_loss=stop_loss,
            highest_price=entry_price,
            trail_pct=pos_tr_drop,
            rvol=getattr(alert, "rvol", 0.0),
            last_price=entry_price,
            entry_cost_remaining=entry_cost,
            stop_loss_pct=pos_sl_pct,
            trail_drop_pct=pos_tr_drop,
            bars_held=0,
            is_early_gap=is_early_gap,
            is_pm_wash=is_pm_wash,
            is_short=is_short,
            trough_price=entry_price,
            is_exc=is_exc_eff,
            is_htf=is_htf,
            decay_roi_1_bars=pos_decay_1_bars,
        )
        self.open_positions[symbol] = pos
        self._save_state()

        row = [
            pos.symbol, pos.entry_time, "OPEN", pos.entry_price, pos.entry_price,
            pos.highest_price, 0, pos.remaining_quantity, round(pos.rvol, 2),
            0.0, 0.0, f"ENTRY(ATR_SL:{pos_sl_pct:.2f}%)", round(entry_cost, 2),
        ]
        with open(self.log_file, "a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(row)

        p_lbl = "PAPER SHORT" if is_short else "PAPER BUY"
        print(
            f"\n[{p_lbl} #{self.trades_today}/{self.max_trades_per_day}] >> {symbol} "
            f"| Qty: {quantity} @ ₹{entry_price:.2f} (Invested: ₹{entry_price * quantity:,.2f}) "
            f"| ATR_SL: ₹{stop_loss:.2f} (-{pos_sl_pct:.2f}%) | EstBuyCost: ₹{entry_cost:.2f}\n"
        )
        return pos

    def _exit_position(self, symbol: str, current_price: float, timestamp: str, reason: str):
        pos = self.open_positions.get(symbol)
        if not pos:
            return

        exit_time = timestamp or now_ist().strftime("%Y-%m-%d %H:%M:%S")
        self._roll_day(_day(exit_time))

        is_short = bool(getattr(pos, "is_short", False))
        exit_price = round(current_price * ((1.0 + self._slip()) if is_short else (1.0 - self._slip())), 2)
        qty = pos.remaining_quantity
        exit_cost = (self.cost_model.order_cost("BUY" if is_short else "SELL", exit_price * qty)
                     if self.cost_model else 0.0)
        self.total_costs += exit_cost
        total_trade_cost = pos.entry_cost_remaining + exit_cost

        gross_pnl = ((pos.entry_price - exit_price) if is_short else (exit_price - pos.entry_price)) * qty
        net_pnl = gross_pnl - total_trade_cost
        ret_pct = (((pos.entry_price - exit_price) if is_short else (exit_price - pos.entry_price)) / pos.entry_price) * 100.0 if pos.entry_price > 0 else 0.0

        prev_net_today = self.realized_net_today
        self.capital += net_pnl
        self.realized_pnl_today += gross_pnl
        self.realized_net_today += net_pnl
        self.day_net_pnl[self.current_day] = self.realized_net_today
        if "SL" in str(reason):
            self.sl_today += 1
            self.day_sl[self.current_day] = self.sl_today
            if self.sl_today >= self.max_sl_per_day:
                self.halted_for_day = True
            if getattr(pos, "is_exc", False) or (self.giveback_guard_inr > 0 and prev_net_today >= self.giveback_guard_inr):
                self.halted_for_day = True
        self.day_pnl[self.current_day] = self.realized_pnl_today
        if net_pnl < 0:
            self.stopouts[symbol] = self.stopouts.get(symbol, 0) + 1

        if (
            (self.max_daily_loss_inr + self.realized_pnl_today) < (self.max_daily_loss_inr * 0.30)
            or self.sl_today >= self.max_sl_per_day
                or (self.daily_profit_lock_inr > 0 and self.realized_pnl_today >= self.daily_profit_lock_inr - 1.0)
        ):
            self.halted_for_day = True

        self.open_positions.pop(symbol, None)
        self.closed_trades.append({
            "symbol": symbol,
            "entry_time": pos.entry_time,
            "exit_time": exit_time,
            "entry_price": pos.entry_price,
            "exit_price": exit_price,
            "qty": qty,
            "gross_pnl": gross_pnl,
            "net_pnl": net_pnl,
            "reason": reason,
        })
        self._save_state()

        row = [
            pos.symbol, pos.entry_time, exit_time, pos.entry_price, exit_price,
            pos.highest_price, qty, 0, round(pos.rvol, 2),
            round(net_pnl, 2), round(ret_pct, 2), reason, round(total_trade_cost, 2),
        ]
        with open(self.log_file, "a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(row)

        halt_msg = " | [!!] DAILY LIMIT HIT — PAPER TRADING HALTED FOR TODAY" if self.halted_for_day else ""
        px_lbl = "PAPER COVER" if is_short else "PAPER SELL"
        print(
            f"\n[{px_lbl} - {reason}] >> {symbol} | Qty: {qty} @ ₹{exit_price:.2f} "
            f"| Gross: ₹{gross_pnl:+,.2f} | Net P&L: ₹{net_pnl:+,.2f} ({ret_pct:+.2f}%) "
            f"| Day Net: ₹{self.realized_net_today:+,.2f} (Gross: ₹{self.realized_pnl_today:+,.2f}){halt_msg}\n"
        )

    def update_price(self, symbol: str, current_price: float, timestamp: str, is_bar_close: bool = True):
        pos = self.open_positions.get(symbol)
        if not pos or current_price <= 0:
            return

        pos.last_price = current_price
        is_short = bool(getattr(pos, "is_short", False))
        if current_price > pos.highest_price:
            pos.highest_price = current_price
        if getattr(pos, "trough_price", 0.0) <= 0.0 or current_price < pos.trough_price:
            pos.trough_price = current_price

        entry_px = pos.entry_price
        peak_px = pos.highest_price
        trough_px = pos.trough_price
        unrealized_pnl = ((entry_px - current_price) if is_short else (current_price - entry_px)) * pos.remaining_quantity
        total_day_pnl = self.realized_pnl_today + unrealized_pnl

        if is_short:
            if pos.stop_loss_pct and current_price >= entry_px * (1.0 + pos.stop_loss_pct / 100.0):
                self._exit_position(symbol, current_price, timestamp, f"SHORT_SL(-{pos.stop_loss_pct:.2f}%)")
                return
            if self.max_daily_loss_inr and total_day_pnl <= -self.max_daily_loss_inr:
                self._exit_position(symbol, current_price, timestamp, f"MAX_LOSS(-₹{self.max_daily_loss_inr:,.0f})")
                return
            if is_bar_close:
                pos.bars_held += 1
            if trough_px <= entry_px * 0.985 and current_price >= entry_px * 0.997:
                self._exit_position(symbol, current_price, timestamp, "SHORT_BE(+0.30%)")
                return
            if pos.bars_held >= 35 and trough_px <= entry_px * 0.988 and current_price >= entry_px * 0.993:
                self._exit_position(symbol, current_price, timestamp, "SHORT_DECAY(+0.70%)")
                return
            if current_price <= entry_px * 0.965:
                self._exit_position(symbol, current_price, timestamp, "SHORT_TP(+3.5%)")
                return
            if trough_px <= entry_px * 0.980 and current_price >= trough_px * 1.010:
                self._exit_position(symbol, current_price, timestamp, "SHORT_TRAIL(-1.0%)")
                return
            return

        pos_sl_pct = pos.stop_loss_pct
        pos_tr_drop = pos.trail_drop_pct

        # 1b. ATR-Normalized Stop-Loss (evaluated before daily cap)
        if pos_sl_pct and current_price <= entry_px * (1.0 - pos_sl_pct / 100.0):
            _sl_lbl = "HTF_SL" if getattr(pos, "is_htf", False) else ("WASH_SL" if getattr(pos, "is_pm_wash", False) else ("GAP_SL" if pos.is_early_gap else "ATR_SL"))
            self._exit_position(symbol, current_price, timestamp, f"{_sl_lbl}(-{pos_sl_pct:.2f}%)")
            return

        # 1c. Hard Daily Loss Cap (tick-level gross MTM + realized)
        if self.max_daily_loss_inr and total_day_pnl <= -self.max_daily_loss_inr:
            self._exit_position(symbol, current_price, timestamp, f"MAX_LOSS(-₹{self.max_daily_loss_inr:,.0f})")
            return

        # 1c-gap. 09:16 Gap-and-Go Trend-Ride Exits
        if pos.is_early_gap:
            gap_be_mult = 1.014 if pos_sl_pct <= 0.60 else 1.020
            if peak_px >= entry_px * gap_be_mult and current_price <= entry_px * 1.0035:
                self._exit_position(symbol, current_price, timestamp, "GAP_BE(+0.35%)")
                return
            if peak_px >= entry_px * 1.035:
                eff_gt = 1.2 if peak_px >= entry_px * 1.060 else 1.8
                if current_price <= peak_px * (1.0 - eff_gt / 100.0):
                    self._exit_position(symbol, current_price, timestamp, f"GAP_TRAIL(-{eff_gt:.1f}%)")
                    return
            if is_bar_close:
                pos.bars_held += 1
                if pos.bars_held == 25 and peak_px < entry_px * 1.015:
                    self._exit_position(symbol, current_price, timestamp, "GAP_TSTOP(25m)")
            return

        if getattr(pos, "is_pm_wash", False):
            if is_bar_close:
                pos.bars_held += 1
            if peak_px >= entry_px * 1.015 and current_price <= entry_px * 1.003:
                self._exit_position(symbol, current_price, timestamp, "WASH_BE(+0.30%)")
                return
            if pos.bars_held >= 35 and peak_px >= entry_px * 1.012 and current_price <= entry_px * 1.007:
                self._exit_position(symbol, current_price, timestamp, "WASH_DECAY(+0.70%)")
                return
            if current_price >= entry_px * 1.050:
                self._exit_position(symbol, current_price, timestamp, "WASH_TP(+5.0%)")
                return
            if peak_px >= entry_px * 1.025 and current_price <= peak_px * 0.988:
                self._exit_position(symbol, current_price, timestamp, "WASH_TRAIL(-1.2%)")
                return
            return

        if getattr(pos, "is_htf", False):
            if is_bar_close:
                pos.bars_held += 1
            if peak_px >= entry_px * 1.050:
                eff_ht = 2.0 if peak_px >= entry_px * 1.080 else pos_tr_drop
                if current_price <= peak_px * (1.0 - eff_ht / 100.0):
                    self._exit_position(symbol, current_price, timestamp, f"HTF_TRAIL(-{eff_ht:.1f}%)")
                    return
            return

        if is_bar_close:
            pos.bars_held += 1
        bars_held = pos.bars_held

        # 1d-0. Early No-Follow-Through Stop (-0.50% while peak < +0.30%)
        no_ft_sl = float(getattr(self, "no_ft_sl_pct", 0.50))
        no_ft_pk = float(getattr(self, "no_ft_max_peak_pct", 0.30))
        if no_ft_sl > 0 and peak_px < entry_px * (1.0 + no_ft_pk / 100.0) and current_price <= entry_px * (1.0 - no_ft_sl / 100.0):
            self._exit_position(symbol, current_price, timestamp, f"NO_FT_SL(-{no_ft_sl:.2f}%)")
            return

        # 1d-1. Tier-1 Cost-Free Lock
        if self.tier1_be_activate_pct and peak_px >= entry_px * (1.0 + self.tier1_be_activate_pct / 100.0):
            if current_price <= entry_px * (1.0 + self.tier1_be_lock_pct / 100.0):
                self._exit_position(symbol, current_price, timestamp, f"TIER1_BE(pk+{self.tier1_be_activate_pct}%)")
                return

        # 1d-2. Tier-2 Breakeven Lock (+0.35% fee-safe floor once trade reaches +2.0% peak)
        if self.breakeven_activate_pct and peak_px >= entry_px * (1.0 + self.breakeven_activate_pct / 100.0):
            if current_price <= entry_px * 1.0035:
                self._exit_position(symbol, current_price, timestamp, f"BREAKEVEN_LOCK(pk+{self.breakeven_activate_pct}%)")
                return

        # 1e. Time-Decay ROI Locks (D1b: 30m on fading tape dBrd15 < -2%, else 60m)
        eff_decay_1 = int(getattr(pos, "decay_roi_1_bars", self.decay_roi_1_bars) or self.decay_roi_1_bars)
        if eff_decay_1 and bars_held >= eff_decay_1 and peak_px >= entry_px * (1.0 + self.decay_roi_1_peak_pct / 100.0):
            if self.decay_roi_1_peak_frac > 0 and peak_px >= entry_px * (1.0 + self.decay_roi_1_peak_pct / 100.0):
                lock_pct = max(self.decay_roi_1_lock_pct, (((peak_px - entry_px) / entry_px) * 100.0) * self.decay_roi_1_peak_frac)
                if current_price <= entry_px * (1.0 + lock_pct / 100.0):
                    self._exit_position(symbol, current_price, timestamp, f"DYN_DECAY_{eff_decay_1}M(+{lock_pct:.1f}%)")
                    return
            elif current_price <= entry_px * (1.0 + self.decay_roi_1_lock_pct / 100.0):
                self._exit_position(symbol, current_price, timestamp, f"DECAY_{eff_decay_1}M(+{self.decay_roi_1_lock_pct:.1f}%)")
                return
        if self.decay_roi_2_bars and bars_held >= self.decay_roi_2_bars and peak_px >= entry_px * (1.0 + self.decay_roi_2_peak_pct / 100.0):
            if current_price <= entry_px * (1.0 + self.decay_roi_2_lock_pct / 100.0):
                self._exit_position(symbol, current_price, timestamp, f"DECAY_90M(+{self.decay_roi_2_lock_pct:.1f}%)")
                return

        # 1f. Per-Trade Take-Profit & Daily Profit Lock (standard [VOL]/[TOP] longs only)
        if self.per_trade_tp_pct and current_price >= entry_px * (1.0 + self.per_trade_tp_pct / 100.0):
            self._exit_position(symbol, current_price, timestamp, f"TP(+{self.per_trade_tp_pct:.1f}%)")
            return
        if self.daily_profit_lock_inr and total_day_pnl >= self.daily_profit_lock_inr:
            self._exit_position(symbol, current_price, timestamp, f"PROFIT_LOCK(+₹{self.daily_profit_lock_inr:,.0f})")
            return

        # 2. ATR-Normalized Trailing Profit Lock
        if self.trail_activate_pct and peak_px >= entry_px * (1.0 + self.trail_activate_pct / 100.0):
            eff_tr_drop = self.progressive_trail_drop_pct if (self.progressive_trail_activate_pct and peak_px >= entry_px * (1.0 + self.progressive_trail_activate_pct / 100.0)) else pos_tr_drop
            if current_price <= peak_px * (1.0 - eff_tr_drop / 100.0):
                pk_pct = ((peak_px - entry_px) / entry_px) * 100.0
                self._exit_position(symbol, current_price, timestamp, f"ATR_TRAIL(pk+{pk_pct:.1f}%)")
                return

        # 3. DOA Stall Exit & Time Stop
        if is_bar_close:
            if self.doa_stall_minutes and bars_held == self.doa_stall_minutes:
                if peak_px < entry_px * (1.0 + self.doa_stall_min_peak_pct / 100.0) and current_price < entry_px:
                    self._exit_position(symbol, current_price, timestamp, f"DOA_STALL({self.doa_stall_minutes}m)")
                    return
            if self.time_stop_minutes and bars_held >= self.time_stop_minutes:
                if peak_px < entry_px * (1.0 + self.time_stop_min_peak_pct / 100.0):
                    self._exit_position(symbol, current_price, timestamp, f"TSTOP({self.time_stop_minutes}m)")

    def close_all_positions(self, current_prices: Optional[Dict[str, float]] = None,
                            timestamp: str = "", reason: str = "EOD_EXIT"):
        if not self.open_positions:
            return
        current_prices = current_prices or {}
        ts = timestamp or now_ist().strftime("%Y-%m-%d %H:%M:%S")
        for sym in list(self.open_positions.keys()):
            pos = self.open_positions[sym]
            px = float(current_prices.get(sym) or pos.last_price or pos.entry_price)
            self._exit_position(sym, px, ts, reason)
