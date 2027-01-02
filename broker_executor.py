import argparse
import csv
import io
import json
import math
import os
import re
import time
from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import NamedTuple, Optional

import requests

from config import API_KEY, BASE_DIR, BASE_URL, get_auth_headers, now_ist
from paper_trader import STALL_PEAK_FRACTION, first_top_budget, stalled_breakout_floor

FULL_CONFIRMATION_SCALE = True      # P2: deploy full 1.0x slot on wide-bar confirmations (fixed 1L)

ORDERS_ENDPOINT = f"{BASE_URL}/orders/regular"
ORDER_BOOK_ENDPOINT = f"{BASE_URL}/orders"
TRADES_ENDPOINT = f"{BASE_URL}/trades"
POSITIONS_ENDPOINT = f"{BASE_URL}/portfolio/cumulative-positions"
HOLDINGS_ENDPOINT = f"{BASE_URL}/portfolio/holdings"
MASTER_ENDPOINT = f"{BASE_URL}/security-master"

TOKEN_MAP_FILE = BASE_DIR / "token_map.json"
LIVE_EQUITY_FILE = BASE_DIR / "live_equity_state.json"
LIVE_DAILY_STATE_FILE = BASE_DIR / "live_daily_state.json"
HDFC_MASTER_CACHE = BASE_DIR / "hdfc_security_master.csv"

HDFC_ALL_IN_COST_RATE = 0.001542
ENTRY_SLIPPAGE_PCT = 0.0020  # +0.20% marketable-limit cap (fills at best ask via NSE price improvement; avoids missing breakout rockets)
EXIT_SLIPPAGE_PCT = 0.002    # Limit buffer for exits; still verified via Order/Trade Book
NO_FT_SL_EXIT_SLIPPAGE_PCT = 0.0015  # Attempt-1 tight near-touch limit for NO_FT_SL (prevents -40bps midcap sweep)
MAX_ENTRY_NOTIONAL = Decimal("100000")
DEFAULT_USER_AGENT = "HDFCInvestRightBot/1.0"
CONNECT_TIMEOUT_SEC = 5.0
ORDER_READ_TIMEOUT_SEC = 10.0
POLL_READ_TIMEOUT_SEC = 8.0
MISSING_ORDER_GRACE_SEC = 30.0
EXIT_RETRY_COOLDOWN_SEC = 5.0
MAX_EXIT_REJECTS = 3
REQUIRE_RECONCILIATION_HALT = True

# Keep False until live InvestRight payload shapes are verified.
LIVE_ORDERS_APPROVED = True

FILLED_STATUSES = {"COMPLETE", "COMPLETED", "EXECUTED", "TRADED", "FILLED"}
TERMINAL_NON_FILL_STATUSES = {
    "CANCELLED",
    "CANCELED",
    "REJECTED",
    "EXPIRED",
    "AUTO CANCELLED",
    "AUTO_CANCELLED",
}
ACTIVE_STATUSES = {
    "OPEN",
    "PENDING",
    "TRIGGER PENDING",
    "TRIGGER_PENDING",
    "PUT ORDER REQ RECEIVED",
    "VALIDATION PENDING",
    "OPEN PENDING",
    "MODIFY PENDING",
    "MODIFY VALIDATION PENDING",
    "CANCEL PENDING",
    "AFTER MARKET ORDER REQ RECEIVED",
    "PARTIAL",
    "PARTIALLY FILLED",
    "PARTIALLY_FILLED",
}
DEFINITE_REJECT_HTTP = {400, 401, 403, 404, 422}
ERROR_STATUS_WORDS = {"error", "failed", "failure", "rejected"}
PRODUCT_ALIASES = {
    "DELIVERY": "DELIVERY",
    "CNC": "DELIVERY",
    "INTRADAY": "INTRADAY",
    "MIS": "INTRADAY",
    "MTF": "MTF",
    "OVERNIGHT": "OVERNIGHT",
}


class OrderSubmitResult(NamedTuple):
    outcome: str  # "SUBMITTED", "REJECTED", "AMBIGUOUS", "BLOCKED"
    order_id: str
    ext_ref: str
    message: str
    http_status: Optional[int] = None


def round_to_tick(price: float, tick_paise: int = 5) -> float:
    """Rounds price (in INR) to an exact multiple of tick_size (given in paise, e.g. 5 -> 0.05)."""
    step = Decimal(str(max(int(tick_paise), 1))) / Decimal("100")
    p = Decimal(str(price))
    rounded = (p / step).quantize(Decimal("1"), rounding=ROUND_HALF_UP) * step
    return float(rounded)


def _parse_circuit_band(message: str) -> Optional[tuple[float, float]]:
    msg = str(message or "")
    if "circuit" not in msg.lower():
        return None
    m = re.search(r":\s*([0-9]+(?:\.[0-9]+)?)\s*-\s*([0-9]+(?:\.[0-9]+)?)", msg)
    if not m:
        return None
    try:
        lo, hi = float(m.group(1)), float(m.group(2))
    except ValueError:
        return None
    return (lo, hi) if (0 < lo < hi) else None


def _clamp_to_circuit(price: float, tick_paise: int, lo: Optional[float], hi: Optional[float]) -> float:
    step = max(int(tick_paise), 1) / 100.0
    p = round_to_tick(price, tick_paise)
    if lo is not None and lo > 0:
        lo_t = round_to_tick(lo, tick_paise)
        if lo_t < lo - 1e-9:
            lo_t = round_to_tick(lo_t + step, tick_paise)
        if p < lo_t:
            p = lo_t
    if hi is not None and hi > 0:
        hi_t = round_to_tick(hi, tick_paise)
        if hi_t > hi + 1e-9:
            hi_t = round_to_tick(hi_t - step, tick_paise)
        if p > hi_t:
            p = hi_t
    return p


def _norm_product(raw: object) -> str:
    val = str(raw or "").strip().upper()
    return PRODUCT_ALIASES.get(val, val)


def _norm_side(raw: object) -> str:
    return str(raw or "").strip().upper()


def _parse_int_field(rec: dict, keys: tuple[str, ...], *, required: bool = False, allow_negative: bool = False) -> Optional[int]:
    raw = next((rec[k] for k in keys if k in rec and rec[k] not in (None, "")), None)
    if raw is None:
        if required:
            raise ValueError(f"Missing integer field {keys[0]}")
        return None
    try:
        dec = Decimal(str(raw))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"Invalid integer field {keys[0]}={raw!r}") from exc
    if not dec.is_finite() or dec != int(dec):
        raise ValueError(f"Non-integer field {keys[0]}={raw!r}")
    val = int(dec)
    if not allow_negative and val < 0:
        raise ValueError(f"Negative field {keys[0]}={raw!r}")
    return val


def _parse_pos_float(rec: dict, keys: tuple[str, ...]) -> float:
    for k in keys:
        raw = rec.get(k)
        if raw in (None, "", 0, "0", "0.0", "0.00"):
            continue
        try:
            val = float(raw)
        except (TypeError, ValueError):
            continue
        if math.isfinite(val) and val > 0:
            return val
    return 0.0


def _extract_broker_rows(payload: object, *, allow_empty: bool = True, nested_key: Optional[str] = None) -> list[dict]:
    if isinstance(payload, list):
        return [r for r in payload if isinstance(r, dict) and r]
    if not isinstance(payload, dict):
        raise ValueError(f"Unexpected broker JSON type: {type(payload).__name__}")

    st = str(payload.get("status") or "").strip().lower()
    if st in ERROR_STATUS_WORDS:
        raise RuntimeError(f"Broker API error: {payload.get('message') or payload.get('error') or payload}")

    if nested_key and nested_key in payload:
        nval = payload[nested_key]
        if isinstance(nval, list):
            return [r for r in nval if isinstance(r, dict) and r]
        if nval is None and allow_empty:
            return []
        raise ValueError(f"Unexpected {nested_key!r} payload type: {type(nval).__name__}")

    if "data" in payload:
        data = payload["data"]
        if data is None:
            if allow_empty:
                return []
            raise ValueError("Empty data payload")
        if isinstance(data, list):
            return [r for r in data if isinstance(r, dict) and r]
        if isinstance(data, dict):
            if nested_key and nested_key in data:
                nval = data[nested_key]
                if isinstance(nval, list):
                    return [r for r in nval if isinstance(r, dict) and r]
                if nval is None and allow_empty:
                    return []
                raise ValueError(f"Unexpected data.{nested_key} type: {type(nval).__name__}")
            if any(k in data for k in ("order_id", "orderId", "trade_id", "tradeId", "security_id", "securityId")):
                return [data]
            if allow_empty and not data:
                return []
            raise ValueError("Unrecognized dict shape inside broker 'data'")
        raise ValueError(f"Unexpected data type: {type(data).__name__}")

    if any(k in payload for k in ("order_id", "orderId", "trade_id", "tradeId", "security_id", "securityId")):
        return [payload]
    if allow_empty and st in {"success", "ok"}:
        return []
    raise ValueError("Unrecognized broker response schema")


def _parse_bool_yn(raw: object) -> Optional[bool]:
    if isinstance(raw, bool):
        return raw
    val = str(raw or "").strip().upper()
    if val in {"YES", "Y", "TRUE", "1"}:
        return True
    if val in {"NO", "N", "FALSE", "0"}:
        return False
    return None


def _parse_order_ts(raw: str) -> Optional[datetime]:
    text = str(raw or "").strip()
    if not text:
        return None
    for fmt in ("%d/%m/%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(text[:19], fmt)
        except ValueError:
            continue
    try:
        dt = datetime.fromisoformat(text[:19])
        return dt.replace(tzinfo=None)
    except ValueError:
        return None


def _parse_order_record(rec: dict) -> dict:
    order_id = str(rec.get("order_id") or rec.get("orderId") or "").strip()
    # Glossary spells this external_reference_rumber; JSON samples use external_reference_number.
    ext_ref = str(
        rec.get("external_reference_number")
        or rec.get("external_reference_rumber")
        or rec.get("externalReferenceNumber")
        or ""
    ).strip()
    status = str(rec.get("status") or rec.get("order_status") or "").strip().upper()
    filled_qty = _parse_int_field(rec, ("filled_quantity", "filledQty", "traded_qty", "tradedQty"), required=True)
    pending_qty = _parse_int_field(rec, ("pending_quantity", "pendingQty"), required=False)
    cancelled_qty = _parse_int_field(rec, ("cancelled_quantity", "cancelledQty"), required=False)
    order_qty = _parse_int_field(rec, ("quantity", "qty", "total_qty"), required=False)
    avg_px = _parse_pos_float(rec, ("average_price", "avgPrice", "traded_price", "execution_price"))
    total_traded_value = _parse_pos_float(rec, ("total_traded_value", "totalTradedValue"))
    msg_parts = []
    for k in ("status_message", "status_message_raw", "rejection_reason", "message"):
        v = str(rec.get(k) or "").strip()
        if v and v not in msg_parts:
            msg_parts.append(v)
    return {
        "order_id": order_id,
        "ext_ref": ext_ref,
        "security_id": str(rec.get("security_id") or rec.get("securityId") or "").strip(),
        "product": _norm_product(rec.get("product")),
        "side": _norm_side(rec.get("transaction_type") or rec.get("transactionType")),
        "status": status,
        "filled_qty": int(filled_qty),
        "pending_qty": pending_qty,
        "cancelled_qty": cancelled_qty,
        "order_qty": order_qty,
        "avg_px": avg_px,
        "total_traded_value": total_traded_value,
        "price": _parse_pos_float(rec, ("price", "limit_price", "order_price")),
        "order_timestamp": str(rec.get("order_timestamp") or rec.get("orderTimestamp") or "").strip(),
        "modification_allowed": _parse_bool_yn(rec.get("modification_allowed")),
        "cancellation_allowed": _parse_bool_yn(rec.get("cancellation_allowed")),
        "message": " | ".join(msg_parts) or status,
    }


def _atomic_write_json(path, payload: dict) -> None:
    tmp = path.with_suffix(".tmp")
    text = json.dumps(payload, indent=2)
    with tmp.open("w", encoding="utf-8") as fh:
        fh.write(text)
        fh.flush()
        os.fsync(fh.fileno())
    tmp.replace(path)


class HDFCBrokerExecutor:
    def __init__(
        self,
        is_live: bool = False,
        max_slots: int = 1,
        slot_amount: float = 100000.0,
        max_trades_per_day: int = 3,
        max_sl_per_day: int = 2,
        max_daily_loss_inr: float = 2000.0,
        base_capital: float = 100000.0,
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
        trail_drop_pct: float = 2.0,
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
        allow_halted_start: bool = False,
    ):
        if is_live and not LIVE_ORDERS_APPROVED and not allow_halted_start:
            raise RuntimeError("Live orders disabled (LIVE_ORDERS_APPROVED=False). Verify payload shapes and flip manually.")
        self.is_live = is_live
        self.allow_halted_start = bool(allow_halted_start)
        self.max_slots = max_slots
        self.slot_amount = slot_amount
        self.max_trades_per_day = max_trades_per_day
        self.max_daily_loss_inr = abs(float(max_daily_loss_inr))
        self.daily_profit_lock_inr = abs(float(daily_profit_lock_inr))
        self.per_trade_tp_pct = float(per_trade_tp_pct)
        self.stop_loss_pct = stop_loss_pct
        self.breakeven_activate_pct = breakeven_activate_pct
        self.trail_activate_pct = trail_activate_pct
        self.trail_drop_pct = trail_drop_pct
        self.progressive_trail_activate_pct = progressive_trail_activate_pct
        self.progressive_trail_drop_pct = progressive_trail_drop_pct
        self.time_stop_minutes = time_stop_minutes
        self.time_stop_min_peak_pct = time_stop_min_peak_pct
        self.atr_sl_mult = atr_sl_mult
        self.atr_sl_min_pct = atr_sl_min_pct
        self.atr_sl_max_pct = atr_sl_max_pct
        self.atr_trail_mult = atr_trail_mult
        self.atr_trail_min_pct = atr_trail_min_pct
        self.atr_trail_max_pct = atr_trail_max_pct
        self.decay_roi_1_bars = int(decay_roi_1_bars)
        self.decay_roi_1_fade_bars = int(decay_roi_1_fade_bars)
        self.decay_roi_1_fade_slope = float(decay_roi_1_fade_slope)
        self.decay_roi_1_peak_pct = decay_roi_1_peak_pct
        self.decay_roi_1_lock_pct = decay_roi_1_lock_pct
        self.decay_roi_1_peak_frac = float(decay_roi_1_peak_frac)
        self.decay_roi_2_bars = decay_roi_2_bars
        self.decay_roi_2_peak_pct = decay_roi_2_peak_pct
        self.decay_roi_2_lock_pct = decay_roi_2_lock_pct
        self.doa_stall_minutes = doa_stall_minutes
        self.doa_stall_min_peak_pct = doa_stall_min_peak_pct
        self.tier1_be_activate_pct = tier1_be_activate_pct
        self.tier1_be_lock_pct = tier1_be_lock_pct
        self.giveback_guard_pct = abs(float(giveback_guard_pct))
        self.weak_breadth_exc_enabled = bool(weak_breadth_exc_enabled)
        self.weak_breadth_exc_min_cushion_pct = abs(float(weak_breadth_exc_min_cushion_pct))
        self.weak_breadth_exc_min_breadth = float(weak_breadth_exc_min_breadth)
        self.weak_breadth_exc_slot_mult = float(weak_breadth_exc_slot_mult)

        self.base_capital = float(base_capital)
        self.daily_loss_pct = float(daily_loss_pct)
        self.compound_equity = bool(compound_equity)
        self.deployable_pct = float(deployable_pct)
        self.unthrottled_slot = bool(unthrottled_slot)
        self.recycle_intraday_profit = bool(recycle_intraday_profit)
        self.strategy_equity = self._load_strategy_equity()
        self.slot_amount = round(self.strategy_equity * self.deployable_pct, 2)
        self.max_daily_loss_inr = round(self.strategy_equity * (self.daily_loss_pct / 100.0), 2)
        self.giveback_guard_inr = round(self.strategy_equity * (self.giveback_guard_pct / 100.0), 2)
        self.weak_breadth_exc_cushion_inr = round(self.strategy_equity * (self.weak_breadth_exc_min_cushion_pct / 100.0), 2)

        self.open_positions = {}
        self.pending_orders = {}
        self.reconciliation_required = False
        self.reconciliation_reason = ""
        self.last_reconciled_at = ""
        self._ext_ref_seq = time.time_ns() % 1_000_000
        self._last_pos_sync_mono: dict[str, float] = {}

        self.trades_today = 0
        self.htf_trades_today = 0
        self.max_sl_per_day = int(max_sl_per_day)
        self.sl_today = 0
        self.realized_pnl_today = 0.0
        self.realized_net_today = 0.0
        self.halted_for_day = False
        self.traded_syms_today = set()
        self._load_daily_state()

        with open(TOKEN_MAP_FILE, "r", encoding="utf-8") as f:
            self.sym_to_tok = json.load(f)
        self.exch_id_to_meta = self._load_hdfc_security_master()

    def _build_headers(self, *, json_body: bool = False) -> dict:
        headers = dict(get_auth_headers() or {})
        if not any(k.lower() == "user-agent" for k in headers):
            headers["User-Agent"] = DEFAULT_USER_AGENT
        if not any(k.lower() == "accept" for k in headers):
            headers["Accept"] = "application/json"
        if json_body and not any(k.lower() == "content-type" for k in headers):
            headers["Content-Type"] = "application/json"
        return headers

    def _next_ext_ref(self) -> str:
        """Numeric external_reference_number <= 20 chars per InvestRight Place Order spec."""
        prefix = now_ist().strftime("%y%m%d%H%M%S")
        while True:
            self._ext_ref_seq = (self._ext_ref_seq + 1) % 1_000_000
            ref = f"{prefix}{self._ext_ref_seq:06d}"
            if ref not in self.pending_orders:
                return ref

    def _load_daily_state(self) -> None:
        today_str = now_ist().strftime("%Y-%m-%d")
        if not LIVE_DAILY_STATE_FILE.exists():
            return
        try:
            data = json.loads(LIVE_DAILY_STATE_FILE.read_text(encoding="utf-8"))
        except Exception as exc:
            raise RuntimeError("Corrupt live_daily_state.json. Reconcile in InvestRight before restarting.") from exc

        has_open = bool(data.get("open_positions"))
        has_pending = bool(data.get("pending_orders"))
        needs_recon = bool(data.get("reconciliation_required"))

        # Check unresolved exposure/halt BEFORE date rollover when reconciliation halting is enabled.
        if needs_recon or has_pending:
            if REQUIRE_RECONCILIATION_HALT:
                self.reconciliation_required = True
                self.reconciliation_reason = str(data.get("reconciliation_reason") or "Unresolved pending orders from prior run")
                self.pending_orders = dict(data.get("pending_orders") or {})
                if has_open:
                    self.open_positions = dict(data["open_positions"])
                if not self.allow_halted_start:
                    raise RuntimeError(
                        f"Reconciliation halt active ({self.reconciliation_reason}). "
                        f"Run `python broker_executor.py --reconcile` or verify InvestRight orders/positions before restarting."
                    )
            else:
                self.reconciliation_required = False
                self.reconciliation_reason = ""
                self.pending_orders = {}
                print("[!] Ignoring prior reconciliation halt / pending orders (REQUIRE_RECONCILIATION_HALT=False).")

        if has_open and not self.open_positions:
            if os.environ.get("ALLOW_ADOPT_OPEN") == "1" or self.allow_halted_start:
                self.open_positions = dict(data["open_positions"])
                print(f"[!] Loaded open positions for adoption/reconciliation: {list(self.open_positions.keys())}")
            else:
                raise RuntimeError("Reconcile open orders and positions in InvestRight before restarting.")

        if data.get("date") != today_str:
            return

        self.trades_today = int(data.get("trades_today", 0))
        self.htf_trades_today = int(data.get("htf_trades_today", 0))
        self.sl_today = int(data.get("sl_today", 0))
        self.realized_pnl_today = float(data.get("realized_pnl_today", 0.0))
        self.realized_net_today = float(data.get("realized_net_today", self.realized_pnl_today))
        self.traded_syms_today = set(data.get("traded_syms_today", []))
        self.last_reconciled_at = str(data.get("last_reconciled_at") or "")
        self.halted_for_day = (
            bool(data.get("halted_for_day", False))
            or (self.realized_pnl_today <= -self.max_daily_loss_inr)
            or (self.sl_today >= self.max_sl_per_day)
        )
        print(
            f"[+] Restored {today_str} live state: Trades={self.trades_today}/{self.max_trades_per_day}, "
            f"SL={self.sl_today}/{self.max_sl_per_day}, Realized=₹{self.realized_pnl_today:+,.2f}, "
            f"Halted={self.halted_for_day}, ReconRequired={self.reconciliation_required}, "
            f"PendingOrders={len(self.pending_orders)}"
        )

    def _save_daily_state(self) -> None:
        today_str = now_ist().strftime("%Y-%m-%d")
        payload = {
            "date": today_str,
            "open_positions": self.open_positions,
            "pending_orders": self.pending_orders,
            "reconciliation_required": self.reconciliation_required,
            "reconciliation_reason": self.reconciliation_reason,
            "last_reconciled_at": self.last_reconciled_at,
            "trades_today": self.trades_today,
            "htf_trades_today": self.htf_trades_today,
            "sl_today": self.sl_today,
            "realized_pnl_today": round(self.realized_pnl_today, 2),
            "realized_net_today": round(self.realized_net_today, 2),
            "halted_for_day": self.halted_for_day,
            "traded_syms_today": sorted(self.traded_syms_today),
        }
        _atomic_write_json(LIVE_DAILY_STATE_FILE, payload)

    def _load_strategy_equity(self) -> float:
        today_str = now_ist().strftime("%Y-%m-%d")
        self._t1_state = {
            "settled_equity": round(self.base_capital, 2),
            "pending_tranches": [],
            "last_session_date": today_str,
        }
        if not self.compound_equity:
            return self.base_capital

        if LIVE_EQUITY_FILE.exists():
            try:
                data = json.loads(LIVE_EQUITY_FILE.read_text(encoding="utf-8"))
                settled = float(data.get("settled_equity", data.get("equity", self.base_capital)))
                tranches = list(data.get("pending_tranches", []))
                last_date = str(data.get("last_session_date", ""))
                if settled > 1000.0:
                    if last_date and today_str > last_date:
                        still_pending = []
                        cleared_total = 0.0
                        for tr in tranches:
                            waited = int(tr.get("sessions_waited", 0)) + 1
                            amt = float(tr.get("amount", 0.0))
                            if waited >= 2:
                                cleared_total += amt
                            else:
                                still_pending.append({
                                    "date": str(tr.get("date", last_date)),
                                    "amount": round(amt, 2),
                                    "sessions_waited": waited,
                                })
                        settled = max(round(settled + cleared_total, 2), 25000.0)
                        tranches = still_pending
                        if cleared_total > 0:
                            print(f"[+] T+1 CNC Settlement Cleared: +₹{cleared_total:,.2f} -> Deployable Equity: ₹{settled:,.2f}")
                    self._t1_state = {
                        "settled_equity": max(round(settled, 2), 25000.0),
                        "pending_tranches": tranches,
                        "last_session_date": today_str,
                    }
                    self._save_strategy_equity(self._t1_state["settled_equity"])
                    pend_sum = sum(float(t.get("amount", 0.0)) for t in tranches)
                    if pend_sum > 0:
                        print(f"[*] T+1 CNC Equity: Deployable ₹{self._t1_state['settled_equity']:,.2f} | Pending T+1 Settlement: ₹{pend_sum:,.2f}")
                    return self._t1_state["settled_equity"]
            except Exception:
                pass
        self._save_strategy_equity(self.base_capital)
        return self.base_capital

    def _record_trade_equity(self, net_pnl: float) -> None:
        if not self.compound_equity:
            return
        today_str = now_ist().strftime("%Y-%m-%d")
        st = getattr(self, "_t1_state", None)
        if not st:
            st = {"settled_equity": round(self.strategy_equity, 2), "pending_tranches": [], "last_session_date": today_str}
            self._t1_state = st
        st["last_session_date"] = today_str
        tranches = st["pending_tranches"]
        today_tr = next((t for t in tranches if t.get("date") == today_str), None)

        if net_pnl >= 0.0:
            if today_tr is not None:
                today_tr["amount"] = round(float(today_tr["amount"]) + net_pnl, 2)
            else:
                tranches.append({"date": today_str, "amount": round(net_pnl, 2), "sessions_waited": 0})
        else:
            rem_loss = float(net_pnl)
            if today_tr is not None and float(today_tr["amount"]) > 0:
                offset = min(float(today_tr["amount"]), abs(rem_loss))
                today_tr["amount"] = round(float(today_tr["amount"]) - offset, 2)
                rem_loss += offset
                if today_tr["amount"] <= 0.01:
                    tranches.remove(today_tr)
            if rem_loss < 0.0:
                st["settled_equity"] = max(round(float(st["settled_equity"]) + rem_loss, 2), 25000.0)

        self.strategy_equity = st["settled_equity"]
        self._save_strategy_equity(self.strategy_equity)

    def _save_strategy_equity(self, equity_val: float) -> None:
        if not self.compound_equity:
            return
        st = getattr(self, "_t1_state", None) or {
            "settled_equity": round(float(equity_val), 2),
            "pending_tranches": [],
            "last_session_date": now_ist().strftime("%Y-%m-%d"),
        }
        payload = {
            "settled_equity": round(float(st["settled_equity"]), 2),
            "pending_tranches": st["pending_tranches"],
            "last_session_date": st["last_session_date"],
            "equity": round(float(st["settled_equity"]), 2),
            "updated_at": now_ist().strftime("%Y-%m-%d %H:%M:%S"),
        }
        _atomic_write_json(LIVE_EQUITY_FILE, payload)

    def _load_hdfc_security_master(self) -> dict:
        today_str = now_ist().strftime("%Y-%m-%d")
        csv_text = ""

        if HDFC_MASTER_CACHE.exists():
            mtime_str = now_ist().fromtimestamp(HDFC_MASTER_CACHE.stat().st_mtime, tz=now_ist().tzinfo).strftime("%Y-%m-%d")
            if mtime_str == today_str:
                csv_text = HDFC_MASTER_CACHE.read_text(encoding="utf-8", errors="ignore")

        if not csv_text:
            print("[*] Downloading HDFC Security Master for OMS security_id & tick_size mapping...")
            resp = requests.get(
                MASTER_ENDPOINT,
                params={"api_key": API_KEY},
                headers=self._build_headers(),
                timeout=(CONNECT_TIMEOUT_SEC, 15.0),
            )
            resp.raise_for_status()
            csv_text = resp.text
            HDFC_MASTER_CACHE.write_text(csv_text, encoding="utf-8")

        mapping = {}
        reader = csv.DictReader(io.StringIO(csv_text))
        for row in reader:
            if (row.get("exchange") or "").strip() == "NSE" and (row.get("instrument_segment") or "").strip() == "EQUITY":
                exch_id = str(row.get("exch_security_id") or "").strip()
                sec_id = str(row.get("security_id") or "").strip()
                try:
                    raw_tick = float(row.get("tick_size") or 5)
                    if 0.0 < raw_tick < 1.0:
                        tick_paise = max(int(round(raw_tick * 100.0)), 1)
                    elif raw_tick >= 1.0:
                        tick_paise = int(round(raw_tick))
                    else:
                        tick_paise = 5
                except ValueError:
                    tick_paise = 5
                if exch_id and sec_id:
                    mapping[exch_id] = {"security_id": sec_id, "tick_paise": tick_paise}

        print(f"[+] Mapped {len(mapping)} NSE EQUITY instruments to HDFC OMS security_ids.")
        return mapping

    def _has_unresolved_symbol_order(self, symbol: str) -> bool:
        if not REQUIRE_RECONCILIATION_HALT:
            return False
        return any(po.get("symbol") == symbol for po in self.pending_orders.values())

    def can_open_new_trade(self) -> tuple[bool, str]:
        if REQUIRE_RECONCILIATION_HALT and self.reconciliation_required:
            return False, f"Reconciliation halt active: {self.reconciliation_reason or 'check broker orders/positions'}"
        if REQUIRE_RECONCILIATION_HALT and self.pending_orders:
            return False, f"Pending order reconciliation required ({len(self.pending_orders)} unresolved)"
        if self.sl_today >= self.max_sl_per_day:
            self.halted_for_day = True
            return False, f"Daily SL limit reached ({self.sl_today}/{self.max_sl_per_day})"
        if self.halted_for_day or self.realized_pnl_today <= -self.max_daily_loss_inr:
            self.halted_for_day = True
            return False, f"Daily loss limit reached (Realized P&L: ₹{self.realized_pnl_today:+,.2f}, Cap: -₹{self.max_daily_loss_inr:,.0f})"
        if self.trades_today >= self.max_trades_per_day:
            return False, f"Daily trade cap reached ({self.trades_today}/{self.max_trades_per_day})"
        if len(self.open_positions) >= self.max_slots:
            return False, f"Active slot busy ({len(self.open_positions)}/{self.max_slots})"
        return True, "OK"

    def _require_review(self, symbol: str, note: str, *, ext_ref: Optional[str] = None) -> None:
        if not REQUIRE_RECONCILIATION_HALT:
            if ext_ref:
                self.pending_orders.pop(ext_ref, None)
            else:
                for k in [k for k, v in self.pending_orders.items() if v.get("symbol") == symbol]:
                    self.pending_orders.pop(k, None)
            self._save_daily_state()
            print(f"\n[!] {symbol} anomaly ({note}) — continuing in autopilot (reconciliation halt disabled).\n")
            return
        self.reconciliation_required = True
        detail = f"{symbol}: {note}"
        if not self.reconciliation_reason:
            self.reconciliation_reason = detail
        elif detail not in self.reconciliation_reason:
            self.reconciliation_reason = f"{self.reconciliation_reason}; {detail}"
        self._save_daily_state()
        print(
            f"\n[!!] RECONCILIATION HALT ({symbol}: {note})\n"
            f"     New entries are BLOCKED until InvestRight orders, trades, and cumulative-positions are reconciled.\n"
        )

    def _send_order(
        self,
        security_id: str,
        side: str,
        quantity: int,
        limit_price: float,
        product: str = "DELIVERY",
        ext_ref: Optional[str] = None,
        allow_intraday_exit: bool = False,
    ) -> OrderSubmitResult:
        ref = str(ext_ref or "")
        if not self.is_live or not LIVE_ORDERS_APPROVED:
            return OrderSubmitResult("BLOCKED", "", ref, "Order routing disabled")
        side_u = side.strip().upper()
        prod_u = _norm_product(product)
        allowed_products = {"DELIVERY", "INTRADAY"} if (allow_intraday_exit and side_u == "BUY") else {"DELIVERY"}
        if side_u not in {"BUY", "SELL"} or prod_u not in allowed_products or quantity <= 0 or not math.isfinite(limit_price) or limit_price <= 0:
            return OrderSubmitResult("BLOCKED", "", ref, "Unsupported order parameters")
        if ref and (not ref.isdigit() or len(ref) > 20):
            return OrderSubmitResult("BLOCKED", "", ref, "external_reference_number must be numeric and <= 20 chars")
        if side_u == "BUY" and not allow_intraday_exit and Decimal(str(limit_price)) * quantity > MAX_ENTRY_NOTIONAL:
            return OrderSubmitResult("BLOCKED", "", ref, "Entry exceeds maximum notional")
        try:
            headers = self._build_headers(json_body=True)
        except PermissionError as exc:
            return OrderSubmitResult("BLOCKED", "", ref, str(exc))

        payload = {
            "exchange": "NSE",
            "instrument_segment": "EQUITY",
            "security_id": str(security_id),
            "transaction_type": side_u,
            "order_type": "LIMIT",
            "product": prod_u,
            "quantity": int(quantity),
            "price": float(limit_price),
            "trigger_price": 0,
            "disclosed_quantity": 0,
            "validity": "DAY",
            "amo": False,
        }
        if ref:
            payload["external_reference_number"] = ref

        try:
            resp = requests.post(
                ORDERS_ENDPOINT,
                params={"api_key": API_KEY},
                headers=headers,
                json=payload,
                timeout=(CONNECT_TIMEOUT_SEC, ORDER_READ_TIMEOUT_SEC),
            )
        except Exception as exc:
            return OrderSubmitResult("AMBIGUOUS", "", ref, f"{type(exc).__name__}: {exc}")

        raw_text = (resp.text or "").strip()
        try:
            res_data = resp.json() if raw_text else None
        except ValueError:
            return OrderSubmitResult("AMBIGUOUS", "", ref, f"HTTP {resp.status_code}: invalid JSON body", resp.status_code)

        if not isinstance(res_data, dict):
            return OrderSubmitResult("AMBIGUOUS", "", ref, f"HTTP {resp.status_code}: non-object response", resp.status_code)

        status_str = str(res_data.get("status") or "").strip().lower()
        data_obj = res_data.get("data") if isinstance(res_data.get("data"), dict) else {}
        order_id = str(
            res_data.get("order_id")
            or res_data.get("orderId")
            or data_obj.get("order_id")
            or data_obj.get("orderId")
            or ""
        ).strip()
        err_msg = str(res_data.get("message") or res_data.get("error") or raw_text or "<empty body>")

        if resp.status_code in (200, 201):
            if order_id and status_str not in ERROR_STATUS_WORDS:
                return OrderSubmitResult("SUBMITTED", order_id, ref, status_str or "submitted", resp.status_code)
            if status_str in ERROR_STATUS_WORDS and not order_id:
                return OrderSubmitResult("REJECTED", "", ref, f"HTTP {resp.status_code}: {err_msg}", resp.status_code)
            return OrderSubmitResult("AMBIGUOUS", "", ref, f"HTTP {resp.status_code}: missing order_id ({err_msg})", resp.status_code)

        if resp.status_code in DEFINITE_REJECT_HTTP and not order_id:
            return OrderSubmitResult("REJECTED", "", ref, f"HTTP {resp.status_code}: {err_msg}", resp.status_code)

        return OrderSubmitResult("AMBIGUOUS", order_id, ref, f"HTTP {resp.status_code}: {err_msg}", resp.status_code)

    def _log_exec_audit(
        self,
        symbol: str,
        side: str,
        sig_ltp: float,
        limit_px: float,
        actual_px: float,
        req_qty: int,
        filled_qty: int,
        fill_state: str,
        fill_note: str,
        sl_pct: float,
        ext_ref: str = "",
        order_id: str = "",
    ):
        try:
            log_dir = BASE_DIR / "logs"
            log_dir.mkdir(exist_ok=True)
            csv_path = log_dir / "live_execution_audit.csv"
            write_hdr = not csv_path.exists()
            slip_bps = (((actual_px - sig_ltp) / sig_ltp) * 10000.0) if (sig_ltp > 0 and actual_px > 0) else 0.0
            with csv_path.open("a", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                if write_hdr:
                    w.writerow([
                        "timestamp", "symbol", "side", "signal_ltp", "limit_px", "actual_px",
                        "slippage_bps", "req_qty", "filled_qty", "fill_state", "fill_note",
                        "sl_pct", "ext_ref", "order_id",
                    ])
                w.writerow([
                    now_ist().strftime("%Y-%m-%d %H:%M:%S"),
                    symbol,
                    side,
                    f"{sig_ltp:.2f}",
                    f"{limit_px:.2f}",
                    f"{actual_px:.2f}",
                    f"{slip_bps:+.1f}",
                    req_qty,
                    filled_qty,
                    fill_state,
                    fill_note,
                    f"{sl_pct:.2f}",
                    ext_ref,
                    order_id,
                ])
        except Exception:
            pass

    def _cancel_order(self, order_id: str) -> tuple[bool, str]:
        if not self.is_live or not LIVE_ORDERS_APPROVED:
            return False, "Order routing disabled"
        try:
            resp = requests.delete(
                f"{ORDERS_ENDPOINT}/{order_id}",
                params={"api_key": API_KEY},
                headers=self._build_headers(),
                timeout=(CONNECT_TIMEOUT_SEC, POLL_READ_TIMEOUT_SEC),
            )
            return (200 <= resp.status_code < 300), f"HTTP {resp.status_code}: {(resp.text or '')[:120]}"
        except Exception as exc:
            return False, f"Cancel err: {type(exc).__name__}: {exc}"

    def fetch_all_orders(self) -> list[dict]:
        resp = requests.get(
            ORDER_BOOK_ENDPOINT,
            params={"api_key": API_KEY},
            headers=self._build_headers(),
            timeout=(CONNECT_TIMEOUT_SEC, POLL_READ_TIMEOUT_SEC),
        )
        resp.raise_for_status()
        rows = _extract_broker_rows(resp.json(), allow_empty=True)
        return [_parse_order_record(r) for r in rows]

    def fetch_all_trades(self) -> list[dict]:
        resp = requests.get(
            TRADES_ENDPOINT,
            params={"api_key": API_KEY},
            headers=self._build_headers(),
            timeout=(CONNECT_TIMEOUT_SEC, POLL_READ_TIMEOUT_SEC),
        )
        resp.raise_for_status()
        return _extract_broker_rows(resp.json(), allow_empty=True)

    def fetch_order_trades(self, order_id: str) -> list[dict]:
        resp = requests.get(
            f"{ORDER_BOOK_ENDPOINT}/{order_id}/trades",
            params={"api_key": API_KEY},
            headers=self._build_headers(),
            timeout=(CONNECT_TIMEOUT_SEC, POLL_READ_TIMEOUT_SEC),
        )
        resp.raise_for_status()
        return _extract_broker_rows(resp.json(), allow_empty=True)

    def fetch_cumulative_positions(self) -> list[dict]:
        resp = requests.get(
            POSITIONS_ENDPOINT,
            params={"api_key": API_KEY},
            headers=self._build_headers(),
            timeout=(CONNECT_TIMEOUT_SEC, POLL_READ_TIMEOUT_SEC),
        )
        resp.raise_for_status()
        return _extract_broker_rows(resp.json(), allow_empty=True, nested_key="net")

    def fetch_holdings(self) -> list[dict]:
        resp = requests.get(
            HOLDINGS_ENDPOINT,
            params={"api_key": API_KEY},
            headers=self._build_headers(),
            timeout=(CONNECT_TIMEOUT_SEC, POLL_READ_TIMEOUT_SEC),
        )
        resp.raise_for_status()
        payload = resp.json()
        # InvestRight returns error code 60014 when portfolio holdings are null/empty.
        if isinstance(payload, dict) and str(payload.get("error_code") or payload.get("code") or "") == "60014":
            return []
        return _extract_broker_rows(payload, allow_empty=True)

    def _poll_order_record(self, order_id: str) -> dict:
        resp = requests.get(
            f"{ORDER_BOOK_ENDPOINT}/{order_id}",
            params={"api_key": API_KEY},
            headers=self._build_headers(),
            timeout=(CONNECT_TIMEOUT_SEC, POLL_READ_TIMEOUT_SEC),
        )
        resp.raise_for_status()
        rows = _extract_broker_rows(resp.json(), allow_empty=False)
        parsed = [_parse_order_record(r) for r in rows]
        matches = [r for r in parsed if r["order_id"] == str(order_id)]
        if not matches:
            raise ValueError(f"Expected >=1 match for order_id={order_id}, got 0")
        if len(matches) > 1:
            term = FILLED_STATUSES | TERMINAL_NON_FILL_STATUSES
            matches.sort(key=lambda r: (r["status"] in term, r["filled_qty"], _parse_order_ts(r["order_timestamp"]) or datetime.min))
            return matches[-1]
        return matches[0]

    def _poll_order_once(self, order_id: str) -> tuple[str, int, float, str]:
        rec = self._poll_order_record(order_id)
        return rec["status"], rec["filled_qty"], rec["avg_px"], rec["message"]

    def _resolve_fill_price(self, order_rec: dict, trades_override: Optional[list[dict]] = None) -> tuple[bool, float, str]:
        filled_qty = order_rec["filled_qty"]
        if filled_qty <= 0:
            return False, 0.0, "ZERO_FILL"

        trades = trades_override
        if trades is None:
            order_id = order_rec["order_id"]
            try:
                trades = self.fetch_order_trades(order_id)
            except Exception:
                try:
                    all_trades = self.fetch_all_trades()
                    trades = [
                        t for t in all_trades
                        if str(t.get("order_id") or t.get("orderId") or "").strip() == str(order_id)
                    ]
                except Exception:
                    trades = []

        if trades:
            qty_sum = 0
            val_sum = 0.0
            unpriced = False
            for t in trades:
                tq = _parse_int_field(
                    t,
                    ("filled_quantity", "filledQuantity", "traded_qty", "tradedQty", "quantity"),
                    required=False,
                )
                if not tq:
                    continue
                tv = _parse_pos_float(t, ("total_traded_value", "totalTradedValue", "trade_value", "tradeValue"))
                tp = _parse_pos_float(
                    t,
                    ("average_price", "averagePrice", "avg_price", "avgPrice", "trade_price", "tradePrice", "price"),
                )
                qty_sum += tq
                if tv > 0:
                    val_sum += tv
                elif tp > 0:
                    val_sum += tp * tq
                else:
                    unpriced = True
            if qty_sum > 0:
                if qty_sum != filled_qty:
                    return False, 0.0, f"TRADE_QTY_MISMATCH(order={filled_qty},trades={qty_sum})"
                if not unpriced and val_sum > 0 and math.isfinite(val_sum / qty_sum):
                    return True, round(val_sum / qty_sum, 4), "trades_vwap"

        if order_rec["avg_px"] > 0 and math.isfinite(order_rec["avg_px"]):
            return True, order_rec["avg_px"], "order_avg_price"

        # InvestRight order samples show average_price: 0.0 while total_traded_value is populated.
        if order_rec["total_traded_value"] > 0:
            derived = order_rec["total_traded_value"] / filled_qty
            if math.isfinite(derived) and derived > 0:
                return True, round(derived, 4), "total_traded_value"

        return False, 0.0, "NO_EXECUTION_PRICE"

    def _verify_order_fill(
        self,
        order_id: str,
        expected_qty: int,
        fallback_price: Optional[float] = None,  # Kept for signature compatibility; never fabricated on live fills.
        wait_sec: float = 1.5,
        cancel_on_timeout: bool = False,
        max_wait_sec: float = 12.0,
    ) -> tuple[str, int, float, str]:
        """Verify terminal full/partial/rejected status from Order Status + Trade Book."""
        if not order_id or order_id == "SUBMITTED":
            return "UNKNOWN", 0, 0.0, "Missing order ID"

        eff_step = max(float(wait_sec), 0.5)
        polls = max(1, int(max_wait_sec / eff_step)) if cancel_on_timeout else 1
        cancel_polls = max(2, int(4.0 / eff_step)) if cancel_on_timeout else 0
        total_polls = polls + cancel_polls

        last_qty = 0
        last_px = 0.0
        last_status = ""
        cancel_note = ""

        try:
            for idx in range(total_polls):
                if cancel_on_timeout and idx == polls:
                    cancel_ok, cancel_msg = self._cancel_order(order_id)
                    cancel_note = f"cancel_ok={cancel_ok} ({cancel_msg})"
                if wait_sec > 0:
                    time.sleep(wait_sec)

                rec = self._poll_order_record(order_id)
                status = rec["status"]
                qty = rec["filled_qty"]
                pending_qty = rec["pending_qty"]
                cancelled_qty = rec["cancelled_qty"]
                last_qty = qty
                last_px = rec["avg_px"]
                last_status = status

                if qty > expected_qty:
                    return "OVERFILL", qty, last_px, f"OVERFILL({qty}>{expected_qty}) {status}"

                if status in FILLED_STATUSES:
                    if pending_qty is not None and pending_qty > 0:
                        continue
                    if qty <= 0:
                        continue
                    px_ok, resolved_px, px_src = self._resolve_fill_price(rec)
                    if not px_ok:
                        if idx < total_polls - 1:
                            continue
                        return "UNKNOWN_PRICE", qty, 0.0, f"{status} [{px_src}]"
                    if qty == expected_qty:
                        return "FILLED", qty, resolved_px, f"{status} [{px_src}]"
                    if pending_qty == 0:
                        return "PARTIAL_FINAL", qty, resolved_px, f"{status}_PARTIAL [{px_src}]"
                    if idx < total_polls - 1:
                        continue
                    return "UNRESOLVED", qty, resolved_px, f"{status}_AMBIGUOUS_PENDING"

                if status in TERMINAL_NON_FILL_STATUSES:
                    # Live InvestRight Cancelled orders retain pending_quantity=qty and cancelled_quantity=0
                    # while locking modification_allowed="No" and cancellation_allowed="No".
                    is_locked_terminal = (
                        rec.get("modification_allowed") is False
                        and rec.get("cancellation_allowed") is False
                    )
                    if pending_qty is not None and pending_qty > 0 and not is_locked_terminal:
                        continue
                    if qty == 0:
                        return "REJECTED", 0, 0.0, rec["message"]
                    terminal_confirmed = (
                        pending_qty == 0
                        or is_locked_terminal
                        or (cancelled_qty is not None and qty + cancelled_qty == expected_qty)
                    )
                    px_ok, resolved_px, px_src = self._resolve_fill_price(rec)
                    if not terminal_confirmed:
                        return "UNRESOLVED", qty, (resolved_px if px_ok else 0.0), f"{status}_UNCONFIRMED_PENDING"
                    if not px_ok:
                        return "UNKNOWN_PRICE", qty, 0.0, f"{status}_PARTIAL [{px_src}]"
                    return "PARTIAL_FINAL", qty, resolved_px, f"{status}_PARTIAL [{px_src}]"

                if status not in ACTIVE_STATUSES and idx >= total_polls - 1:
                    break

            extra = f"; {cancel_note}" if cancel_note else ""
            return "UNRESOLVED", last_qty, last_px, f"{last_status or 'NO_TERMINAL'}{extra}"
        except Exception as exc:
            return "UNKNOWN", last_qty, last_px, f"{type(exc).__name__}: {exc}"

    def _finalize_entry_position(self, pending: dict, actual_qty: int, actual_px: float, fill_state: str, fill_time: Optional[str] = None) -> dict:
        symbol = pending["symbol"]
        ltp = float(pending.get("signal_ltp") or actual_px)
        already = int(pending.get("applied_fill_qty") or 0)
        delta_qty = actual_qty - already
        if delta_qty <= 0:
            return self.open_positions.get(symbol, {})

        if symbol in self.open_positions:
            pos = self.open_positions[symbol]
            old_q = int(pos["quantity"])
            new_q = old_q + delta_qty
            old_cost = float(pos["entry_price"]) * old_q
            new_cost = actual_px * actual_qty - float(pending.get("applied_fill_val") or 0.0)
            pos["entry_price"] = round((old_cost + max(new_cost, 0.0)) / new_q, 4)
            pos["quantity"] = new_q
            pos["last_price"] = ltp
            pos["peak_price"] = max(float(pos["peak_price"]), actual_px, ltp)
            pos["trough_price"] = min(float(pos.get("trough_price", actual_px)), actual_px, ltp)
            if pending.get("order_id"):
                pos["order_id"] = pending["order_id"]
        else:
            self.trades_today += 1
            if bool(pending.get("is_htf", False)):
                self.htf_trades_today += 1
            self.traded_syms_today.add(symbol)
            self.open_positions[symbol] = {
                "entry_price": actual_px,
                "entry_time": fill_time or pending.get("created_at") or now_ist().strftime("%Y-%m-%d %H:%M:%S"),
                "peak_price": max(actual_px, ltp),
                "trough_price": min(actual_px, ltp),
                "quantity": delta_qty,
                "order_id": pending.get("order_id", ""),
                "ext_ref": pending.get("ext_ref", ""),
                "product": _norm_product(pending.get("product") or "DELIVERY"),
                "last_price": ltp,
                "security_id": pending["security_id"],
                "tick_paise": int(pending.get("tick_paise") or 5),
                "stop_loss_pct": float(pending.get("stop_loss_pct") or self.stop_loss_pct),
                "trail_drop_pct": float(pending.get("trail_drop_pct") or self.trail_drop_pct),
                "decay_roi_1_bars": int(pending.get("decay_roi_1_bars") or self.decay_roi_1_bars),
                "bars_held": 0,
                "closing": False,
                "exit_reject_count": 0,
                "last_exit_attempt_ts": 0.0,
                "is_early_gap": bool(pending.get("is_early_gap", False)),
                "is_pm_wash": bool(pending.get("is_pm_wash", False)),
                "is_htf": bool(pending.get("is_htf", False)),
                "is_exc": bool(pending.get("is_exc", False)),
                "fill_state": fill_state,
            }
        pending["applied_fill_qty"] = actual_qty
        pending["applied_fill_val"] = round(actual_px * actual_qty, 4)
        return self.open_positions[symbol]

    def _apply_exit_fill(self, symbol: str, exit_qty: int, exit_px: float, reason: str, order_id: str, fill_state: str, *, is_terminal_partial: bool = False) -> None:
        pos = self.open_positions.get(symbol)
        if not pos or exit_qty <= 0:
            return
        is_short = bool(pos.get("is_short", False))
        limit_px = float(pos.get("last_exit_limit_px") or exit_px)
        applied_qty = min(int(pos["quantity"]), int(exit_qty))
        pnl = ((pos["entry_price"] - exit_px) if is_short else (exit_px - pos["entry_price"])) * applied_qty
        ret_pct = (((pos["entry_price"] - exit_px) if is_short else (exit_px - pos["entry_price"])) / pos["entry_price"]) * 100.0

        prev_net_today = self.realized_net_today
        self.realized_pnl_today += pnl
        est_fee = ((pos["entry_price"] + exit_px) * applied_qty) * (HDFC_ALL_IN_COST_RATE / 2.0)
        self.realized_net_today += (pnl - est_fee)
        self._record_trade_equity(pnl - est_fee)

        if applied_qty < int(pos["quantity"]):
            pos["quantity"] = int(pos["quantity"]) - applied_qty
            if is_terminal_partial:
                pos["closing"] = False
                pos.pop("exit_order_id", None)
                pos.pop("exit_ext_ref", None)
            self._save_daily_state()
            print(f"\n[PARTIAL EXIT - {reason}] >> {symbol}: exited {applied_qty} @ ₹{exit_px:.2f}, remaining {pos['quantity']}\n")
            return

        if "SL" in str(reason):
            self.sl_today += 1
            if pos.get("is_exc") or (self.giveback_guard_inr > 0 and prev_net_today >= self.giveback_guard_inr):
                self.halted_for_day = True
        if self.sl_today >= self.max_sl_per_day or self.realized_pnl_today <= -self.max_daily_loss_inr:
            self.halted_for_day = True
        self.open_positions.pop(symbol, None)
        self._save_daily_state()

        halt_msg = ""
        if self.halted_for_day:
            halt_msg = f" | [!!] DAILY HALT ACTIVE (Realized ₹{self.realized_pnl_today:+,.2f})"
        exit_lbl = "LIVE COVER" if is_short else "LIVE SELL"
        print(
            f"\n[{exit_lbl} - {reason}] >> {symbol} ({pos['security_id']}) | Qty: {applied_qty} "
            f"| Fill: ₹{exit_px:.2f} (Limit ₹{limit_px:.2f}) | P&L: ₹{pnl:+,.2f} ({ret_pct:+.2f}%) "
            f"| Day Realized: ₹{self.realized_pnl_today:+,.2f} | OrderID: {order_id} ({fill_state}){halt_msg}\n"
        )

    def _extract_broker_tday_qty(self, positions: list[dict]) -> dict[tuple[str, str], int]:
        broker_tday_qty: dict[tuple[str, str], int] = {}
        for p in positions:
            sec_id = str(p.get("security_id") or p.get("securityId") or "").strip()
            prod = _norm_product(p.get("product"))
            if not sec_id:
                continue
            t_net = _parse_int_field(p, ("t_day_net_qty", "tDayNetQty"), required=False, allow_negative=True)
            if t_net is None:
                tb = _parse_int_field(p, ("t_day_buy_quantity", "tDayBuyQuantity"), required=False) or 0
                ts = _parse_int_field(p, ("t_day_sell_qty", "tDaySellQty"), required=False) or 0
                cf_b = _parse_int_field(p, ("cf_buy_qty", "cfBuyQty"), required=False) or 0
                cf_s = _parse_int_field(p, ("cf_sell_qty", "cfSellQty"), required=False) or 0
                if tb or ts:
                    t_net = tb - ts
                elif cf_b == 0 and cf_s == 0:
                    t_net = _parse_int_field(p, ("net_qty", "netQty"), required=False, allow_negative=True) or 0
                else:
                    t_net = 0
            key = (sec_id, prod)
            broker_tday_qty[key] = broker_tday_qty.get(key, 0) + int(t_net)
        return broker_tday_qty

    def _find_external_exit_fill(
        self,
        security_id: str,
        product: str,
        exit_side: str,
        needed_qty: int,
        entry_time: str,
        fallback_px: float,
    ) -> tuple[bool, float, str, str]:
        entry_dt = _parse_order_ts(str(entry_time or ""))
        try:
            orders = self.fetch_all_orders()
            trades = self.fetch_all_trades()
        except Exception as exc:
            return False, float(fallback_px), f"EXT_FALLBACK({type(exc).__name__})", "EXTERNAL"
        trades_by_oid: dict[str, list[dict]] = {}
        for t in trades:
            oid = str(t.get("order_id") or t.get("orderId") or "").strip()
            if oid:
                trades_by_oid.setdefault(oid, []).append(t)

        cands = []
        for o in orders:
            if o["security_id"] != str(security_id) or o["product"] != _norm_product(product) or o["side"] != _norm_side(exit_side):
                continue
            if o["filled_qty"] <= 0:
                continue
            if o["status"] not in FILLED_STATUSES and o["status"] not in TERMINAL_NON_FILL_STATUSES:
                continue
            ord_dt = _parse_order_ts(o.get("order_timestamp") or "")
            if entry_dt is not None and ord_dt is not None and (ord_dt - entry_dt).total_seconds() < -5.0:
                continue
            cands.append((ord_dt or datetime.min, o))
        if not cands:
            return False, float(fallback_px), "EXT_NO_ORDER_MATCH", "EXTERNAL"

        cands.sort(key=lambda pair: pair[0], reverse=True)
        matched_qty = 0
        matched_val = 0.0
        matched_oids = []
        srcs = []
        for _, o in cands:
            if matched_qty >= needed_qty:
                break
            px_ok, px_val, px_src = self._resolve_fill_price(o, trades_override=trades_by_oid.get(o["order_id"]))
            if not px_ok or px_val <= 0:
                continue
            take_q = min(int(o["filled_qty"]), needed_qty - matched_qty)
            matched_qty += take_q
            matched_val += px_val * take_q
            matched_oids.append(o["order_id"])
            srcs.append(px_src)
        if matched_qty > 0 and matched_val > 0:
            avg_px = round(matched_val / matched_qty, 4)
            return True, avg_px, f"EXT_SYNC[{srcs[0]}]", ",".join(matched_oids)
        return False, float(fallback_px), "EXT_NO_PRICE", cands[0][1]["order_id"]

    def _sync_external_exit(
        self,
        symbol: str,
        pos: dict,
        close_qty: int,
        fallback_px: float,
        reason: str,
        *,
        is_partial: bool = False,
    ) -> None:
        is_short = bool(pos.get("is_short", False))
        exit_side = "BUY" if is_short else "SELL"
        prod = "INTRADAY" if is_short else _norm_product(pos.get("product") or "DELIVERY")
        found, ex_px, px_src, ex_oid = self._find_external_exit_fill(
            str(pos["security_id"]), prod, exit_side, int(close_qty),
            str(pos.get("entry_time") or ""), float(fallback_px),
        )
        pos["closing"] = False
        pos.pop("exit_order_id", None)
        pos.pop("exit_ext_ref", None)
        self._log_exec_audit(
            symbol, exit_side, float(fallback_px), float(fallback_px), float(ex_px),
            int(close_qty), int(close_qty), px_src if found else "EXTERNAL_FALLBACK",
            reason, float(pos.get("stop_loss_pct", self.stop_loss_pct)), order_id=ex_oid,
        )
        self._apply_exit_fill(
            symbol, int(close_qty), float(ex_px), reason, ex_oid, px_src, is_terminal_partial=is_partial
        )

    def reconcile_with_broker(self, *, confirm_missing: bool = False, strict_all_symbols: bool = True) -> tuple[bool, str]:
        """Reconcile pending_orders & open_positions against HDFC orders, trades, and cumulative-positions."""
        notes = []
        blockers = []

        try:
            orders = self.fetch_all_orders()
            trades = self.fetch_all_trades()
            positions = self.fetch_cumulative_positions()
        except Exception as exc:
            msg = f"Broker reconciliation fetch failed ({type(exc).__name__}: {exc})"
            self.reconciliation_required = True
            self.reconciliation_reason = msg
            self._save_daily_state()
            return False, msg

        orders_by_id = {o["order_id"]: o for o in orders if o["order_id"]}
        orders_by_ref = {o["ext_ref"]: o for o in orders if o["ext_ref"]}
        trades_by_oid: dict[str, list[dict]] = {}
        for t in trades:
            oid = str(t.get("order_id") or t.get("orderId") or "").strip()
            if oid:
                trades_by_oid.setdefault(oid, []).append(t)

        # Aggregate broker T-day net quantities by (security_id, normalized product).
        broker_tday_qty = self._extract_broker_tday_qty(positions)

        claimed_oids = {
            str(po.get("order_id") or "").strip()
            for po in self.pending_orders.values()
            if po.get("order_id")
        }
        now_dt = now_ist()
        for ext_ref in list(self.pending_orders.keys()):
            pend = self.pending_orders[ext_ref]
            sym = pend["symbol"]
            oid = str(pend.get("order_id") or "").strip()
            rec = orders_by_id.get(oid) if oid else None
            if rec is None:
                rec = orders_by_ref.get(ext_ref)
            if rec is None and not oid:
                # InvestRight overwrites external_reference_number with STAPI...; fall back only on a unique fingerprint match.
                pend_sec = str(pend.get("security_id") or "").strip()
                pend_prod = _norm_product(pend.get("product") or "DELIVERY")
                pend_side = _norm_side(pend.get("side") or ("BUY" if pend.get("intent") == "ENTRY" else "SELL"))
                pend_qty = int(pend.get("quantity") or 0)
                pend_px = float(pend.get("limit_price") or 0.0)
                pend_dt = _parse_order_ts(str(pend.get("created_at") or ""))
                cands = []
                for o in orders:
                    if not o["order_id"] or o["order_id"] in claimed_oids:
                        continue
                    if o["security_id"] != pend_sec or o["product"] != pend_prod or o["side"] != pend_side:
                        continue
                    if o["order_qty"] != pend_qty:
                        continue
                    if pend_px <= 0 or o["price"] <= 0 or abs(o["price"] - pend_px) > 0.001:
                        continue
                    ord_dt = _parse_order_ts(o.get("order_timestamp") or "")
                    if pend_dt is None or ord_dt is None:
                        continue
                    delta_s = (ord_dt - pend_dt).total_seconds()
                    if -5.0 <= delta_s <= 120.0:
                        cands.append(o)
                if len(cands) == 1:
                    rec = cands[0]
                    claimed_oids.add(rec["order_id"])
                    notes.append(f"Matched {sym} by fingerprint (HDFC ext_ref={rec['ext_ref'] or 'none'})")
                elif len(cands) > 1:
                    blockers.append(f"Multiple candidate orders ({len(cands)}) match {ext_ref} ({sym}) after STAPI ext_ref overwrite")
                    continue
            if rec is None:
                created_str = str(pend.get("created_at") or "")
                age_sec = 0.0
                if created_str:
                    try:
                        age_sec = (now_dt.replace(tzinfo=None) - datetime.fromisoformat(created_str[:19])).total_seconds()
                    except ValueError:
                        age_sec = 0.0
                sec_key = (str(pend["security_id"]), _norm_product(pend.get("product") or "DELIVERY"))
                if confirm_missing and age_sec >= MISSING_ORDER_GRACE_SEC and broker_tday_qty.get(sec_key, 0) == 0:
                    if pend.get("intent") == "EXIT" and sym in self.open_positions:
                        self.open_positions[sym]["closing"] = False
                        self.open_positions[sym].pop("exit_order_id", None)
                        self.open_positions[sym].pop("exit_ext_ref", None)
                    self.pending_orders.pop(ext_ref, None)
                    notes.append(f"Cleared missing {sym} ({ext_ref}) via confirm_missing")
                else:
                    blockers.append(f"Order {ext_ref} ({sym}) not yet found in Order Book (age {age_sec:.0f}s)")
                continue

            if rec["order_id"]:
                pend["order_id"] = rec["order_id"]
            pend["status"] = rec["status"]
            pend["filled_qty"] = rec["filled_qty"]
            pend["updated_at"] = now_dt.strftime("%Y-%m-%d %H:%M:%S")

            expected_qty = int(pend.get("quantity") or 0)
            if rec["filled_qty"] > expected_qty:
                blockers.append(f"OVERFILL on {sym} ({rec['order_id']}): filled={rec['filled_qty']} > ordered={expected_qty}")
                continue

            is_locked_terminal = (
                rec.get("modification_allowed") is False
                and rec.get("cancellation_allowed") is False
            )
            is_filled_term = rec["status"] in FILLED_STATUSES and rec["pending_qty"] in (None, 0) and rec["filled_qty"] > 0
            is_nonfill_term = rec["status"] in TERMINAL_NON_FILL_STATUSES and (
                rec["pending_qty"] == 0
                or is_locked_terminal
                or (rec["filled_qty"] == 0 and rec["pending_qty"] is None)
                or (rec["cancelled_qty"] is not None and rec["filled_qty"] + rec["cancelled_qty"] == expected_qty)
            )

            if not (is_filled_term or is_nonfill_term):
                blockers.append(f"Order {rec['order_id'] or ext_ref} ({sym}) still active: {rec['status']} filled={rec['filled_qty']} pending={rec['pending_qty']}")
                continue

            if is_filled_term and rec["filled_qty"] < expected_qty and rec["pending_qty"] is None:
                blockers.append(f"Order {rec['order_id']} ({sym}) partial with unknown pending_quantity")
                continue

            if rec["filled_qty"] == 0:
                if pend.get("intent") == "EXIT" and sym in self.open_positions:
                    self.open_positions[sym]["closing"] = False
                    self.open_positions[sym].pop("exit_order_id", None)
                    self.open_positions[sym].pop("exit_ext_ref", None)
                self.pending_orders.pop(ext_ref, None)
                notes.append(f"Resolved {sym} ({rec['order_id']}) as 0-fill {rec['status']}")
                continue

            px_ok, resolved_px, px_src = self._resolve_fill_price(rec, trades_override=trades_by_oid.get(rec["order_id"]))
            if not px_ok:
                blockers.append(f"Missing/mismatched execution price for {sym} ({rec['order_id']}): {px_src}")
                continue

            pend["avg_price"] = resolved_px
            already = int(pend.get("applied_fill_qty") or 0)
            delta_qty = rec["filled_qty"] - already
            if pend.get("intent") == "ENTRY":
                if delta_qty > 0:
                    self._finalize_entry_position(pend, rec["filled_qty"], resolved_px, f"RECON_{rec['status']}")
                notes.append(f"Reconciled ENTRY {sym}: {rec['filled_qty']} @ ₹{resolved_px:.2f} [{px_src}]")
            else:
                if delta_qty > 0 and sym in self.open_positions:
                    orig_pos_qty = int(pend.get("orig_pos_qty") or expected_qty)
                    is_term_partial = rec["filled_qty"] < orig_pos_qty
                    self._apply_exit_fill(
                        sym,
                        delta_qty,
                        resolved_px,
                        str(pend.get("reason") or "RECON_EXIT"),
                        rec["order_id"],
                        f"RECON_{rec['status']}",
                        is_terminal_partial=is_term_partial,
                    )
                    pend["applied_fill_qty"] = rec["filled_qty"]
                elif sym in self.open_positions and rec["filled_qty"] < int(pend.get("orig_pos_qty") or expected_qty):
                    self.open_positions[sym]["closing"] = False
                    self.open_positions[sym].pop("exit_order_id", None)
                    self.open_positions[sym].pop("exit_ext_ref", None)
                notes.append(f"Reconciled EXIT {sym}: {rec['filled_qty']} @ ₹{resolved_px:.2f} [{px_src}]")

            self.pending_orders.pop(ext_ref, None)

        # Cross-check local open_positions against broker T-day cumulative-positions.
        local_tday_qty: dict[tuple[str, str], int] = {}
        local_syms_by_key: dict[tuple[str, str], str] = {}
        for sym, pos in self.open_positions.items():
            sec_id = str(pos.get("security_id") or "").strip()
            prod = _norm_product(pos.get("product") or ("INTRADAY" if pos.get("is_short") else "DELIVERY"))
            signed_qty = -int(pos["quantity"]) if pos.get("is_short") else int(pos["quantity"])
            key = (sec_id, prod)
            local_tday_qty[key] = local_tday_qty.get(key, 0) + signed_qty
            local_syms_by_key[key] = sym

        if strict_all_symbols:
            check_keys = set(local_tday_qty.keys()) | {k for k, q in broker_tday_qty.items() if q != 0}
        else:
            tracked_secs = {str(p.get("security_id") or "").strip() for p in self.open_positions.values()}
            check_keys = set(local_tday_qty.keys()) | {k for k, q in broker_tday_qty.items() if q != 0 and k[0] in tracked_secs}

        for key in sorted(check_keys):
            lq = local_tday_qty.get(key, 0)
            bq = broker_tday_qty.get(key, 0)
            if lq != bq:
                lbl = local_syms_by_key.get(key, key[0])
                blockers.append(f"Position mismatch {lbl} {key}: local={lq}, broker_tday_net={bq}")

        if blockers:
            self.reconciliation_required = True
            self.reconciliation_reason = "; ".join(blockers)
            self._save_daily_state()
            report = " | ".join(notes + [f"BLOCKERS: {self.reconciliation_reason}"])
            return False, report

        self.reconciliation_required = False
        self.reconciliation_reason = ""
        self.last_reconciled_at = now_dt.strftime("%Y-%m-%d %H:%M:%S")
        self._save_daily_state()
        report = " | ".join(notes) if notes else "Clean: orders and cumulative-positions match local state"
        return True, report

    def is_cushioned_weak_breadth(self, breadth_ratio: float, breadth_tot: int = 1) -> bool:
        if not self.weak_breadth_exc_enabled or breadth_tot <= 0:
            return False
        return (
            self.trades_today > 0
            and self.sl_today == 0
            and self.realized_net_today >= self.weak_breadth_exc_cushion_inr
            and (self.weak_breadth_exc_min_breadth <= breadth_ratio < 0.50)
        )

    def evaluate_entry(self, alert, fill_price: float = None, fill_time: str = None, is_exc: bool = False):
        if FULL_CONFIRMATION_SCALE and getattr(alert, 'confirmation_scale', 0.0) > 0:
            alert.confirmation_scale = 1.0
        symbol = alert.symbol
        if symbol in self.open_positions or symbol in self.traded_syms_today or self._has_unresolved_symbol_order(symbol):
            return None

        allowed, reason = self.can_open_new_trade()
        if not allowed:
            print(f"  --> [SKIPPED {symbol}: {reason}]")
            return None

        ltp = fill_price or alert.current_price
        if ltp <= 0:
            return None

        exch_token = str(self.sym_to_tok.get(symbol) or "").strip()
        meta = self.exch_id_to_meta.get(exch_token)
        if not meta:
            print(f"\n[-] Order Aborted for {symbol}: No HDFC security_id found for exch_token={exch_token}.\n")
            return None

        is_early_gap = bool(getattr(alert, "is_early_gap", False))
        is_pm_wash = bool(getattr(alert, "is_pm_wash", False))
        is_htf = bool(getattr(alert, "is_htf", False) or getattr(alert, "direction", "") == "HIGH TIGHT FLAG")
        is_exc_eff = bool(is_exc or getattr(alert, "is_exc", False))
        atr_pct = getattr(alert, "atr_pct", None)
        if is_early_gap:
            pos_sl_pct = float(getattr(alert, "early_sl_pct", 0.75) or 0.75)
            pos_tr_drop = 0.65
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

        if self.unthrottled_slot and self.realized_pnl_today >= 0.0:
            eff_slot_amount = self.slot_amount + (min(self.realized_pnl_today, 4500.0) if self.recycle_intraday_profit else 0.0)
        else:
            rem_room = max((self.max_daily_loss_inr + self.realized_pnl_today) - (self.strategy_equity * 0.0006), 0.0)
            eff_slot_amount = min(self.slot_amount, rem_room / (pos_sl_pct / 100.0)) if pos_sl_pct > 0 else self.slot_amount
        if is_exc_eff:
            eff_slot_amount *= self.weak_breadth_exc_slot_mult
        if is_htf and pos_sl_pct > 0:
            htf_risk = float(getattr(alert, "htf_risk_inr", 1200.0) or 1200.0)
            eff_slot_amount = min(eff_slot_amount, htf_risk / (pos_sl_pct / 100.0))
        conf_scale = float(getattr(alert, "confirmation_scale", 1.0))
        if conf_scale <= 0.0:
            return None
        eff_slot_amount *= conf_scale
        pre_top_slot = eff_slot_amount
        eff_slot_amount = first_top_budget(eff_slot_amount, getattr(alert, "direction", ""), self.trades_today)
        half_first_top = eff_slot_amount < pre_top_slot
        a3_capped = False
        if getattr(alert, "breadth_sector_half", False):
            cap_mult = float(getattr(alert, "breadth_sector_slot_mult", 0.5))
            a3_cap = self.slot_amount * cap_mult
            if eff_slot_amount > a3_cap:
                eff_slot_amount = a3_cap
                a3_capped = True
        size_notes = []
        if half_first_top:
            size_notes.append("half-TOP")
        if conf_scale < 1.0:
            size_notes.append(f"conf {conf_scale:.2f}x")
        if a3_capped:
            size_notes.append("A3-50%")
        _b_slope15 = float(getattr(alert, "breadth_slope15", 0.0) or 0.0)
        pos_decay_1_bars = (
            self.decay_roi_1_fade_bars
            if (self.decay_roi_1_fade_bars and _b_slope15 < self.decay_roi_1_fade_slope)
            else self.decay_roi_1_bars
        )
        if pos_decay_1_bars != self.decay_roi_1_bars:
            size_notes.append(f"fade-decay {pos_decay_1_bars}m")
        size_lbl = f" [{' | '.join(size_notes)}]" if size_notes else ""
        limit_price = round_to_tick(ltp * (1.0 + ENTRY_SLIPPAGE_PCT), meta["tick_paise"])
        if not math.isfinite(limit_price) or limit_price <= 0:
            return None
        quantity = int(min(eff_slot_amount, float(MAX_ENTRY_NOTIONAL)) // limit_price)
        if quantity < 1:
            return None

        if not self.is_live:
            print(f"\n[SIMULATED LIVE] >> BUY (DELIVERY) {symbol} ({meta['security_id']}) | Qty: {quantity}{size_lbl} @ Limit ₹{limit_price:.2f} (LTP ₹{ltp:.2f}) | SL: {pos_sl_pct:.2f}%\n")
            return None

        # Persist write-ahead intent BEFORE placing the HTTP request.
        ext_ref = self._next_ext_ref()
        created_ts = fill_time or now_ist().strftime("%Y-%m-%d %H:%M:%S")
        pending_entry = {
            "ext_ref": ext_ref,
            "intent": "ENTRY",
            "symbol": symbol,
            "security_id": meta["security_id"],
            "tick_paise": meta["tick_paise"],
            "side": "BUY",
            "product": "DELIVERY",
            "quantity": quantity,
            "limit_price": limit_price,
            "signal_ltp": ltp,
            "stop_loss_pct": pos_sl_pct,
            "trail_drop_pct": pos_tr_drop,
            "decay_roi_1_bars": pos_decay_1_bars,
            "is_early_gap": is_early_gap,
            "is_pm_wash": is_pm_wash,
            "is_htf": is_htf,
            "is_exc": is_exc_eff,
            "order_id": "",
            "status": "SENDING",
            "filled_qty": 0,
            "applied_fill_qty": 0,
            "applied_fill_val": 0.0,
            "avg_price": 0.0,
            "created_at": created_ts,
            "updated_at": created_ts,
            "reason": getattr(alert, "direction", "ENTRY"),
        }
        self.pending_orders[ext_ref] = pending_entry
        try:
            self._save_daily_state()
        except Exception as exc:
            self.pending_orders.pop(ext_ref, None)
            print(f"\n[-] Aborted BUY {symbol}: failed to persist write-ahead intent ({exc}).\n")
            return None

        res = self._send_order(meta["security_id"], "BUY", quantity, limit_price, product="DELIVERY", ext_ref=ext_ref)
        if res.outcome == "BLOCKED":
            self.pending_orders.pop(ext_ref, None)
            self._save_daily_state()
            print(f"\n[-] BUY {symbol} blocked pre-send: {res.message}\n")
            return None

        if res.outcome == "REJECTED":
            self.pending_orders.pop(ext_ref, None)
            self._save_daily_state()
            self._log_exec_audit(symbol, "BUY", ltp, limit_price, 0.0, quantity, 0, "REJECTED", res.message, pos_sl_pct, ext_ref=ext_ref)
            print(f"\n[-] BUY {symbol} definitively rejected: {res.message}\n")
            return None

        if res.outcome == "AMBIGUOUS":
            pending_entry["status"] = "AMBIGUOUS"
            pending_entry["order_id"] = res.order_id
            pending_entry["note"] = res.message
            pending_entry["updated_at"] = now_ist().strftime("%Y-%m-%d %H:%M:%S")
            self._log_exec_audit(symbol, "BUY", ltp, limit_price, 0.0, quantity, 0, "AMBIGUOUS", res.message, pos_sl_pct, ext_ref=ext_ref, order_id=res.order_id)
            self._require_review(symbol, f"Ambiguous entry submission ({res.message})")
            return None

        pending_entry["order_id"] = res.order_id
        pending_entry["status"] = "SUBMITTED"
        pending_entry["updated_at"] = now_ist().strftime("%Y-%m-%d %H:%M:%S")
        self._save_daily_state()

        fill_state, actual_qty, actual_px, fill_note = self._verify_order_fill(
            res.order_id, quantity, ltp, wait_sec=1.5, cancel_on_timeout=True, max_wait_sec=12.0
        )
        self._log_exec_audit(
            symbol, "BUY", ltp, limit_price, actual_px, quantity, actual_qty,
            fill_state, fill_note, pos_sl_pct, ext_ref=ext_ref, order_id=res.order_id,
        )

        if fill_state == "REJECTED":
            self.pending_orders.pop(ext_ref, None)
            self._save_daily_state()
            print(f"\n[-] BUY OrderID {res.order_id} NOT FILLED / CANCELLED ({fill_note}) — slot kept free.\n")
            return None

        valid_terminal = (
            fill_state in {"FILLED", "PARTIAL_FINAL"}
            and 0 < actual_qty <= quantity
            and actual_px > 0
            and math.isfinite(actual_px)
        )
        if not valid_terminal:
            pending_entry["status"] = fill_state
            pending_entry["filled_qty"] = actual_qty
            pending_entry["avg_price"] = actual_px
            pending_entry["note"] = fill_note
            pending_entry["updated_at"] = now_ist().strftime("%Y-%m-%d %H:%M:%S")
            # Track verified filled exposure even while halted so it isn't forgotten locally.
            if 0 < actual_qty <= quantity and actual_px > 0 and math.isfinite(actual_px):
                self._finalize_entry_position(pending_entry, actual_qty, actual_px, fill_state, fill_time=fill_time)
            self._require_review(symbol, f"{fill_state}:{fill_note}")
            return None

        pos = self._finalize_entry_position(pending_entry, actual_qty, actual_px, fill_state, fill_time=fill_time)
        self.pending_orders.pop(ext_ref, None)
        self._save_daily_state()
        print(
            f"\n[LIVE BUY #{self.trades_today}/{self.max_trades_per_day}] >> {symbol} ({meta['security_id']}) | Qty: {actual_qty}{size_lbl} "
            f"| Fill: ₹{actual_px:.2f} (Limit ₹{limit_price:.2f}) | SL: {pos_sl_pct:.2f}% | OrderID: {res.order_id} ({fill_state})\n"
        )
        return pos

    def _exit_position(self, symbol: str, current_price: float, reason: str):
        pos = self.open_positions.get(symbol)
        if not pos or pos.get("closing"):
            return
        if self._has_unresolved_symbol_order(symbol):
            print(f"  --> [SKIPPED EXIT {symbol}: unresolved order already pending reconciliation]")
            return
        reason_u = str(reason or "").upper()
        is_eod_exit = "EOD" in reason_u
        is_no_ft_sl = "NO_FT_SL" in reason_u
        is_urgent_exit = is_eod_exit or ("MAX_LOSS" in reason_u) or (("SL" in reason_u) and not is_no_ft_sl)
        last_attempt = float(pos.get("last_exit_attempt_ts") or 0.0)
        if self.is_live and not is_eod_exit and last_attempt > 0 and (time.monotonic() - last_attempt) < EXIT_RETRY_COOLDOWN_SEC:
            return

        pos["closing"] = True
        is_short = bool(pos.get("is_short", False))
        exit_side = "BUY" if is_short else "SELL"
        product_type = "INTRADAY" if is_short else _norm_product(pos.get("product") or "DELIVERY")
        if self.is_live and not is_short:
            _b_key = (str(pos["security_id"]), product_type)
            _cur_qty = int(pos["quantity"])
            try:
                _b_qty_map = self._extract_broker_tday_qty(self.fetch_cumulative_positions())
                _b_qty = _b_qty_map.get(_b_key)
            except Exception as _pos_exc:
                _b_qty = None
                print(f"[!] Pre-exit position check failed for {symbol} ({type(_pos_exc).__name__}: {_pos_exc}) — proceeding.")
            if _b_qty is not None and _b_qty <= 0:
                print(f"[+] {symbol}: broker {_b_key} already flat (t_day_net_qty={_b_qty}) — syncing external close.")
                self._sync_external_exit(symbol, pos, _cur_qty, current_price, f"EXT_CLOSE({reason})")
                return
            if _b_qty is not None and 0 < _b_qty < _cur_qty:
                _ext_qty = _cur_qty - _b_qty
                print(f"[!] {symbol}: broker holds {_b_qty}/{_cur_qty} {product_type} — syncing {_ext_qty} externally closed.")
                self._sync_external_exit(symbol, pos, _ext_qty, current_price, f"EXT_PARTIAL({reason})", is_partial=True)
                pos = self.open_positions.get(symbol)
                if not pos:
                    return
                pos["closing"] = True
        rej_so_far = int(pos.get("exit_reject_count") or 0)
        if rej_so_far >= 2:
            eff_exit_slip = max(EXIT_SLIPPAGE_PCT, 0.015)
        elif rej_so_far == 1:
            eff_exit_slip = max(EXIT_SLIPPAGE_PCT, 0.004) if is_no_ft_sl else max(EXIT_SLIPPAGE_PCT, 0.008)
        elif is_no_ft_sl:
            eff_exit_slip = NO_FT_SL_EXIT_SLIPPAGE_PCT
        elif is_urgent_exit:
            eff_exit_slip = max(EXIT_SLIPPAGE_PCT, 0.004)
        else:
            eff_exit_slip = EXIT_SLIPPAGE_PCT
        exit_mult = (1.0 + eff_exit_slip) if is_short else (1.0 - eff_exit_slip)
        limit_price = _clamp_to_circuit(
            current_price * exit_mult,
            pos["tick_paise"],
            pos.get("circuit_low"),
            pos.get("circuit_high"),
        )
        pos["last_exit_limit_px"] = limit_price

        if not self.is_live:
            self._apply_exit_fill(symbol, int(pos["quantity"]), current_price, reason, "SIM", "SIMULATED")
            return

        pos["last_exit_attempt_ts"] = time.monotonic()
        ext_ref = self._next_ext_ref()
        created_ts = now_ist().strftime("%Y-%m-%d %H:%M:%S")
        orig_qty = int(pos["quantity"])
        pending_exit = {
            "ext_ref": ext_ref,
            "intent": "EXIT",
            "symbol": symbol,
            "security_id": pos["security_id"],
            "tick_paise": pos["tick_paise"],
            "side": exit_side,
            "product": product_type,
            "quantity": orig_qty,
            "orig_pos_qty": orig_qty,
            "limit_price": limit_price,
            "signal_ltp": current_price,
            "stop_loss_pct": float(pos.get("stop_loss_pct", self.stop_loss_pct)),
            "order_id": "",
            "status": "SENDING",
            "filled_qty": 0,
            "applied_fill_qty": 0,
            "applied_fill_val": 0.0,
            "avg_price": 0.0,
            "created_at": created_ts,
            "updated_at": created_ts,
            "reason": reason,
        }
        pos["exit_ext_ref"] = ext_ref
        self.pending_orders[ext_ref] = pending_exit
        try:
            self._save_daily_state()
        except Exception as exc:
            self.pending_orders.pop(ext_ref, None)
            pos["closing"] = False
            pos.pop("exit_ext_ref", None)
            print(f"\n[-] Aborted EXIT {symbol}: failed to persist write-ahead intent ({exc}).\n")
            return

        res = self._send_order(
            pos["security_id"],
            exit_side,
            orig_qty,
            limit_price,
            product=product_type,
            ext_ref=ext_ref,
            allow_intraday_exit=is_short,
        )
        if res.outcome == "BLOCKED":
            self.pending_orders.pop(ext_ref, None)
            pos["closing"] = False
            pos.pop("exit_ext_ref", None)
            self._save_daily_state()
            print(f"\n[-] EXIT {symbol} blocked pre-send: {res.message}\n")
            return

        if res.outcome == "REJECTED":
            self.pending_orders.pop(ext_ref, None)
            pos.pop("exit_ext_ref", None)
            _cb = _parse_circuit_band(res.message)
            if _cb is not None:
                pos["circuit_low"], pos["circuit_high"] = _cb
                print(f"[*] {symbol}: captured circuit band ₹{_cb[0]:.2f}-₹{_cb[1]:.2f}; clamping retry exit limit.")
            rej_count = int(pos.get("exit_reject_count") or 0) + 1
            pos["exit_reject_count"] = rej_count
            self._log_exec_audit(
                symbol, exit_side, current_price, limit_price, 0.0, orig_qty, 0,
                "REJECTED", res.message, pos.get("stop_loss_pct", self.stop_loss_pct), ext_ref=ext_ref,
            )
            if res.http_status in {401, 403} or rej_count >= MAX_EXIT_REJECTS:
                # Keep closing=True to stop hammering the API; require manual/reconciliation intervention.
                self._require_review(symbol, f"Exit rejected {rej_count}x ({res.message})")
            else:
                pos["closing"] = False
                self._save_daily_state()
                print(f"\n[-] EXIT {symbol} rejected ({rej_count}/{MAX_EXIT_REJECTS}): {res.message} — retry after cooldown.\n")
            return

        if res.outcome == "AMBIGUOUS":
            resolved_oid = res.order_id
            if not resolved_oid:
                time.sleep(1.5)
                try:
                    _all_ord = self.fetch_all_orders()
                    _b_qty_map = self._extract_broker_tday_qty(self.fetch_cumulative_positions())
                    _b_key = (str(pos["security_id"]), product_type)
                    _b_qty = _b_qty_map.get(_b_key)
                    _claimed = {
                        str(po.get("order_id") or "").strip()
                        for _k, po in self.pending_orders.items()
                        if _k != ext_ref and po.get("order_id")
                    }
                    _pend_dt = _parse_order_ts(created_ts)
                    _cands = []
                    for _o in _all_ord:
                        if not _o["order_id"] or _o["order_id"] in _claimed:
                            continue
                        if _o["security_id"] != str(pos["security_id"]) or _o["product"] != product_type or _o["side"] != exit_side:
                            continue
                        if _o["order_qty"] != orig_qty or _o["price"] <= 0 or abs(_o["price"] - limit_price) > 0.001:
                            continue
                        _odt = _parse_order_ts(_o.get("order_timestamp") or "")
                        if _pend_dt is None or _odt is None:
                            continue
                        if -5.0 <= (_odt - _pend_dt).total_seconds() <= 120.0:
                            _cands.append(_o)
                    if len(_cands) == 1:
                        resolved_oid = _cands[0]["order_id"]
                        print(f"[+] Recovered AMBIGUOUS exit for {symbol}: matched OrderID {resolved_oid} in Order Book.")
                    elif len(_cands) == 0 and not is_short and _b_qty is not None and _b_qty <= 0:
                        self.pending_orders.pop(ext_ref, None)
                        pos.pop("exit_ext_ref", None)
                        self._sync_external_exit(symbol, pos, orig_qty, current_price, f"EXT_CLOSE({reason})")
                        return
                    elif len(_cands) == 0 and _b_qty is not None and (
                        (not is_short and _b_qty == orig_qty)
                        or (is_short and _b_qty == -orig_qty)
                    ):
                        self.pending_orders.pop(ext_ref, None)
                        pos.pop("exit_ext_ref", None)
                        rej_count = int(pos.get("exit_reject_count") or 0) + 1
                        pos["exit_reject_count"] = rej_count
                        self._log_exec_audit(
                            symbol, exit_side, current_price, limit_price, 0.0, orig_qty, 0,
                            "AMBIGUOUS_RETRY", res.message, pos.get("stop_loss_pct", self.stop_loss_pct), ext_ref=ext_ref,
                        )
                        if rej_count >= MAX_EXIT_REJECTS:
                            self._require_review(symbol, f"Exit HTTP/ambiguous failure {rej_count}x ({res.message})")
                        else:
                            pos["closing"] = False
                            self._save_daily_state()
                            print(f"\n[!] EXIT {symbol} absent in OMS after AMBIGUOUS ({res.message[:110]}) — retry {rej_count}/{MAX_EXIT_REJECTS} unlocked.\n")
                        return
                except Exception as _rec_exc:
                    res = res._replace(message=f"{res.message} | recovery check failed: {type(_rec_exc).__name__}: {_rec_exc}")
            if not resolved_oid:
                # Keep pos["closing"] = True so no duplicate SELL can be placed.
                pending_exit["status"] = "AMBIGUOUS"
                pending_exit["order_id"] = res.order_id
                pending_exit["note"] = res.message
                pending_exit["updated_at"] = now_ist().strftime("%Y-%m-%d %H:%M:%S")
                self._log_exec_audit(
                    symbol, exit_side, current_price, limit_price, 0.0, orig_qty, 0,
                    "AMBIGUOUS", res.message, pos.get("stop_loss_pct", self.stop_loss_pct), ext_ref=ext_ref, order_id=res.order_id,
                )
                self._require_review(symbol, f"Ambiguous exit submission ({res.message})")
                return
            res = res._replace(order_id=resolved_oid)

        pending_exit["order_id"] = res.order_id
        pending_exit["status"] = "SUBMITTED"
        pending_exit["updated_at"] = now_ist().strftime("%Y-%m-%d %H:%M:%S")
        pos["exit_order_id"] = res.order_id
        self._save_daily_state()

        fill_state, filled_qty, actual_exit_px, fill_note = self._verify_order_fill(
            res.order_id, orig_qty, current_price, wait_sec=1.5, cancel_on_timeout=True, max_wait_sec=12.0
        )
        self._log_exec_audit(
            symbol, exit_side, current_price, limit_price, actual_exit_px, orig_qty, filled_qty,
            fill_state, fill_note, pos.get("stop_loss_pct", self.stop_loss_pct), ext_ref=ext_ref, order_id=res.order_id,
        )

        if fill_state == "REJECTED" and filled_qty == 0:
            self.pending_orders.pop(ext_ref, None)
            pos.pop("exit_order_id", None)
            pos.pop("exit_ext_ref", None)
            _cb = _parse_circuit_band(fill_note)
            if _cb is not None:
                pos["circuit_low"], pos["circuit_high"] = _cb
                print(f"[*] {symbol}: captured circuit band ₹{_cb[0]:.2f}-₹{_cb[1]:.2f}; clamping retry exit limit.")
            rej_count = int(pos.get("exit_reject_count") or 0) + 1
            pos["exit_reject_count"] = rej_count
            if rej_count >= MAX_EXIT_REJECTS:
                self._require_review(symbol, f"Exit order {res.order_id} cancelled/rejected {rej_count}x ({fill_note})")
            else:
                pos["closing"] = False
                self._save_daily_state()
                print(f"\n[-] Exit OrderID {res.order_id} rejected/cancelled with 0 qty ({rej_count}/{MAX_EXIT_REJECTS}) — retry after cooldown.\n")
            return

        valid_terminal = (
            fill_state in {"FILLED", "PARTIAL_FINAL"}
            and 0 < filled_qty <= orig_qty
            and actual_exit_px > 0
            and math.isfinite(actual_exit_px)
        )
        if not valid_terminal:
            # Keep pos["closing"] = True so a second SELL cannot accidentally flip short.
            pending_exit["status"] = fill_state
            pending_exit["filled_qty"] = filled_qty
            pending_exit["avg_price"] = actual_exit_px
            pending_exit["note"] = fill_note
            pending_exit["updated_at"] = now_ist().strftime("%Y-%m-%d %H:%M:%S")
            pos["reported_exit_qty"] = filled_qty
            self._require_review(symbol, f"Exit {fill_state}:{fill_note}")
            return

        pos["exit_reject_count"] = 0
        self.pending_orders.pop(ext_ref, None)
        is_term_partial = filled_qty < orig_qty
        self._apply_exit_fill(
            symbol, filled_qty, actual_exit_px, reason, res.order_id, fill_state, is_terminal_partial=is_term_partial
        )

    def update_price(self, symbol: str, current_price: float, timestamp: str, is_bar_close: bool = True):
        pos = self.open_positions.get(symbol)
        if not pos or current_price <= 0:
            return
        pos["last_price"] = current_price
        if self.is_live and not pos.get("closing") and not self._has_unresolved_symbol_order(symbol):
            _now_m = time.monotonic()
            _last_m = self._last_pos_sync_mono.get(symbol)
            if _last_m is None:
                self._last_pos_sync_mono[symbol] = _now_m
            elif (_now_m - _last_m) >= 60.0:
                self._last_pos_sync_mono[symbol] = _now_m
                _is_s = bool(pos.get("is_short", False))
                _prod = "INTRADAY" if _is_s else _norm_product(pos.get("product") or "DELIVERY")
                _key = (str(pos["security_id"]), _prod)
                try:
                    _b_qty = self._extract_broker_tday_qty(self.fetch_cumulative_positions()).get(_key)
                except Exception:
                    _b_qty = None
                if _b_qty is not None and ((not _is_s and _b_qty <= 0) or (_is_s and _b_qty >= 0)):
                    _found, _ex_px, _px_src, _ex_oid = self._find_external_exit_fill(
                        str(pos["security_id"]), _prod, ("BUY" if _is_s else "SELL"),
                        int(pos["quantity"]), str(pos.get("entry_time") or ""), float(current_price),
                    )
                    if _found:
                        self._last_pos_sync_mono.pop(symbol, None)
                        self._log_exec_audit(
                            symbol, ("BUY" if _is_s else "SELL"), float(current_price), float(current_price),
                            float(_ex_px), int(pos["quantity"]), int(pos["quantity"]), _px_src,
                            "EXT_CLOSE(LIVE_SYNC)", float(pos.get("stop_loss_pct", self.stop_loss_pct)), order_id=_ex_oid,
                        )
                        self._apply_exit_fill(symbol, int(pos["quantity"]), float(_ex_px), "EXT_CLOSE(LIVE_SYNC)", _ex_oid, _px_src)
                        return
        is_short = bool(pos.get("is_short", False))
        prior_peak = pos["peak_price"]
        if current_price > pos["peak_price"]:
            pos["peak_price"] = current_price
        if current_price < pos.get("trough_price", pos["entry_price"]):
            pos["trough_price"] = current_price

        entry_px = pos["entry_price"]
        peak_px = pos["peak_price"]
        trough_px = pos.get("trough_price", entry_px)

        unrealized_pnl = ((entry_px - current_price) if is_short else (current_price - entry_px)) * pos["quantity"]
        total_day_pnl = self.realized_pnl_today + unrealized_pnl

        if is_short:
            pos_sl_pct = pos.get("stop_loss_pct", 1.0)
            if pos_sl_pct and current_price >= entry_px * (1.0 + pos_sl_pct / 100.0):
                self._exit_position(symbol, current_price, f"SHORT_SL(-{pos_sl_pct:.2f}%)")
                return
            if self.max_daily_loss_inr and total_day_pnl <= -self.max_daily_loss_inr:
                self._exit_position(symbol, current_price, f"MAX_LOSS(-₹{self.max_daily_loss_inr:,.0f})")
                return
            if is_bar_close:
                pos["bars_held"] = pos.get("bars_held", 0) + 1
            bh = pos.get("bars_held", 0)
            if trough_px <= entry_px * 0.985 and current_price >= entry_px * 0.997:
                self._exit_position(symbol, current_price, "SHORT_BE(+0.30%)")
                return
            if bh >= 35 and trough_px <= entry_px * 0.988 and current_price >= entry_px * 0.993:
                self._exit_position(symbol, current_price, "SHORT_DECAY(+0.70%)")
                return
            if current_price <= entry_px * 0.965:
                self._exit_position(symbol, current_price, "SHORT_TP(+3.5%)")
                return
            if trough_px <= entry_px * 0.980 and current_price >= trough_px * 1.010:
                self._exit_position(symbol, current_price, "SHORT_TRAIL(-1.0%)")
                return
            return

        pos_sl_pct = pos.get("stop_loss_pct", self.stop_loss_pct)
        pos_tr_drop = pos.get("trail_drop_pct", self.trail_drop_pct)

        if pos_sl_pct and current_price <= entry_px * (1.0 - pos_sl_pct / 100.0):
            _sl_lbl = "HTF_SL" if pos.get("is_htf") else ("WASH_SL" if pos.get("is_pm_wash") else ("GAP_SL" if pos.get("is_early_gap") else "ATR_SL"))
            self._exit_position(symbol, current_price, f"{_sl_lbl}(-{pos_sl_pct:.2f}%)")
            return

        if self.max_daily_loss_inr and total_day_pnl <= -self.max_daily_loss_inr:
            self._exit_position(symbol, current_price, f"MAX_LOSS(-₹{self.max_daily_loss_inr:,.0f})")
            return

        if pos.get("is_early_gap"):
            gap_be_mult = 1.014 if pos_sl_pct <= 0.60 else 1.020
            if peak_px >= entry_px * gap_be_mult and current_price <= entry_px * 1.0035:
                self._exit_position(symbol, current_price, "GAP_BE(+0.35%)")
                return
            if peak_px >= entry_px * 1.035:
                eff_gt = 1.2 if peak_px >= entry_px * 1.060 else 1.8
                if current_price <= peak_px * (1.0 - eff_gt / 100.0):
                    self._exit_position(symbol, current_price, f"GAP_TRAIL(-{eff_gt:.1f}%)")
                    return
            if is_bar_close:
                pos["bars_held"] = pos.get("bars_held", 0) + 1
                if pos["bars_held"] == 25 and peak_px < entry_px * 1.015:
                    self._exit_position(symbol, current_price, "GAP_TSTOP(25m)")
            return

        if pos.get("is_pm_wash"):
            if is_bar_close:
                pos["bars_held"] = pos.get("bars_held", 0) + 1
            bh = pos.get("bars_held", 0)
            if peak_px >= entry_px * 1.015 and current_price <= entry_px * 1.003:
                self._exit_position(symbol, current_price, "WASH_BE(+0.30%)")
                return
            if bh >= 35 and peak_px >= entry_px * 1.012 and current_price <= entry_px * 1.007:
                self._exit_position(symbol, current_price, "WASH_DECAY(+0.70%)")
                return
            if current_price >= entry_px * 1.050:
                self._exit_position(symbol, current_price, "WASH_TP(+5.0%)")
                return
            if peak_px >= entry_px * 1.025 and current_price <= peak_px * 0.988:
                self._exit_position(symbol, current_price, "WASH_TRAIL(-1.2%)")
                return
            return

        if pos.get("is_htf"):
            if is_bar_close:
                pos["bars_held"] = pos.get("bars_held", 0) + 1
            if peak_px >= entry_px * 1.050:
                eff_ht = 2.0 if peak_px >= entry_px * 1.080 else pos_tr_drop
                if current_price <= peak_px * (1.0 - eff_ht / 100.0):
                    self._exit_position(symbol, current_price, f"HTF_TRAIL(-{eff_ht:.1f}%)")
                    return
            return

        if is_bar_close:
            pos["bars_held"] = pos.get("bars_held", 0) + 1
        bars_held = pos.get("bars_held", 0)
        no_ft_sl = float(getattr(self, "no_ft_sl_pct", 0.50))
        no_ft_pk = float(getattr(self, "no_ft_max_peak_pct", 0.30))
        if self.is_live and (
            (no_ft_pk > 0 and prior_peak < entry_px * (1.0 + no_ft_pk / 100.0) <= peak_px)
            or prior_peak < entry_px * (1.0 + STALL_PEAK_FRACTION) <= peak_px
            or prior_peak < entry_px * 1.02 <= peak_px
        ):
            self._save_daily_state()

        if no_ft_sl > 0 and peak_px < entry_px * (1.0 + no_ft_pk / 100.0) and current_price <= entry_px * (1.0 - no_ft_sl / 100.0):
            self._exit_position(symbol, current_price, f"NO_FT_SL(-{no_ft_sl:.2f}%)")
            return

        if self.tier1_be_activate_pct and peak_px >= entry_px * (1.0 + self.tier1_be_activate_pct / 100.0):
            if current_price <= entry_px * (1.0 + self.tier1_be_lock_pct / 100.0):
                self._exit_position(symbol, current_price, f"TIER1_BE(pk+{self.tier1_be_activate_pct}%)")
                return

        if self.breakeven_activate_pct and peak_px >= entry_px * (1.0 + self.breakeven_activate_pct / 100.0):
            if current_price <= entry_px * 1.0035:
                self._exit_position(symbol, current_price, f"BREAKEVEN_LOCK(pk+{self.breakeven_activate_pct}%)")
                return

        eff_decay_1 = int(pos.get("decay_roi_1_bars") or self.decay_roi_1_bars)
        if eff_decay_1 and bars_held >= eff_decay_1 and peak_px >= entry_px * (1.0 + self.decay_roi_1_peak_pct / 100.0):
            if self.decay_roi_1_peak_frac > 0 and peak_px >= entry_px * (1.0 + self.decay_roi_1_peak_pct / 100.0):
                lock_pct = max(self.decay_roi_1_lock_pct, (((peak_px - entry_px) / entry_px) * 100.0) * self.decay_roi_1_peak_frac)
                if current_price <= entry_px * (1.0 + lock_pct / 100.0):
                    self._exit_position(symbol, current_price, f"DYN_DECAY_{eff_decay_1}M(+{lock_pct:.1f}%)")
                    return
            elif current_price <= entry_px * (1.0 + self.decay_roi_1_lock_pct / 100.0):
                self._exit_position(symbol, current_price, f"DECAY_{eff_decay_1}M(+{self.decay_roi_1_lock_pct:.1f}%)")
                return
        if self.decay_roi_2_bars and bars_held >= self.decay_roi_2_bars and peak_px >= entry_px * (1.0 + self.decay_roi_2_peak_pct / 100.0):
            if current_price <= entry_px * (1.0 + self.decay_roi_2_lock_pct / 100.0):
                self._exit_position(symbol, current_price, f"DECAY_90M(+{self.decay_roi_2_lock_pct:.1f}%)")
                return

        if self.per_trade_tp_pct and current_price >= entry_px * (1.0 + self.per_trade_tp_pct / 100.0):
            self._exit_position(symbol, current_price, f"TP(+{self.per_trade_tp_pct:.1f}%)")
            return
        if self.daily_profit_lock_inr and total_day_pnl >= self.daily_profit_lock_inr:
            self._exit_position(symbol, current_price, f"PROFIT_LOCK(+₹{self.daily_profit_lock_inr:,.0f})")
            return

        if self.trail_activate_pct and peak_px >= entry_px * (1.0 + self.trail_activate_pct / 100.0):
            eff_tr_drop = self.progressive_trail_drop_pct if (self.progressive_trail_activate_pct and peak_px >= entry_px * (1.0 + self.progressive_trail_activate_pct / 100.0)) else pos_tr_drop
            if current_price <= peak_px * (1.0 - eff_tr_drop / 100.0):
                pk_pct = ((peak_px - entry_px) / entry_px) * 100.0
                self._exit_position(symbol, current_price, f"ATR_TRAIL(pk+{pk_pct:.1f}%)")
                return

        if peak_px >= entry_px * (1.0 + STALL_PEAK_FRACTION):
            entry_ts_str = str(pos.get("entry_time") or "")
            if len(entry_ts_str) >= 16 and len(str(timestamp or "")) >= 16:
                try:
                    elapsed_min = int(
                        (datetime.fromisoformat(str(timestamp)[:16]) - datetime.fromisoformat(entry_ts_str[:16])).total_seconds() // 60
                    )
                except ValueError:
                    elapsed_min = bars_held
            else:
                elapsed_min = bars_held
            stall_floor = stalled_breakout_floor(entry_px, peak_px, max(elapsed_min, 0), peak_fraction=STALL_PEAK_FRACTION)
            if stall_floor and current_price <= stall_floor:
                self._exit_position(symbol, current_price, "STALL_60M")
                return

        if is_bar_close:
            if self.doa_stall_minutes and bars_held == self.doa_stall_minutes:
                if peak_px < entry_px * (1.0 + self.doa_stall_min_peak_pct / 100.0) and current_price < entry_px:
                    self._exit_position(symbol, current_price, f"DOA_STALL({self.doa_stall_minutes}m)")
                    return
            if self.time_stop_minutes and bars_held >= self.time_stop_minutes:
                if peak_px < entry_px * (1.0 + self.time_stop_min_peak_pct / 100.0):
                    self._exit_position(symbol, current_price, f"TSTOP({self.time_stop_minutes}m)")

    def close_all_positions(self, current_prices=None, timestamp="", reason="EOD_EXIT"):
        current_prices = current_prices or {}
        for sym in list(self.open_positions.keys()):
            pos = self.open_positions[sym]
            if pos.get("closing") or self._has_unresolved_symbol_order(sym):
                print(
                    f"\n[!!] {reason} MANUAL ACTION REQUIRED: {sym} (Qty {pos['quantity']}) "
                    f"has an unresolved/closing order — verify and square off in InvestRight!\n"
                )
                continue
            px = float(current_prices.get(sym) or pos.get("last_price") or pos["entry_price"])
            self._exit_position(sym, px, reason)
        if self.pending_orders:
            print(f"\n[!!] {reason} WARNING: {len(self.pending_orders)} unresolved pending order(s) remain in live_daily_state.json.\n")


def _main():
    parser = argparse.ArgumentParser(description="HDFC InvestRight broker executor reconciliation CLI")
    parser.add_argument("--reconcile", action="store_true", help="Reconcile pending orders and open positions against InvestRight")
    parser.add_argument("--confirm-missing", action="store_true", help="Clear ambiguous orders verified absent after grace window with 0 position")
    parser.add_argument("--ignore-other-symbols", action="store_true", help="Only enforce position match on bot-tracked securities")
    args = parser.parse_args()
    if not args.reconcile:
        parser.print_help()
        return

    ex = HDFCBrokerExecutor(is_live=False, allow_halted_start=True)
    ok, report = ex.reconcile_with_broker(
        confirm_missing=args.confirm_missing,
        strict_all_symbols=not args.ignore_other_symbols,
    )
    print(f"[{'PASS' if ok else 'HALTED'}] {report}")
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    _main()
