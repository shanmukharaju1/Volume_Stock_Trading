import csv
import io
import json
import math
import time
from decimal import Decimal, ROUND_HALF_UP
import requests
from config import API_KEY, BASE_DIR, BASE_URL, get_auth_headers, now_ist

ORDERS_ENDPOINT = f"{BASE_URL}/orders/regular"
ORDER_BOOK_ENDPOINT = f"{BASE_URL}/orders"
MASTER_ENDPOINT = f"{BASE_URL}/security-master"
TOKEN_MAP_FILE = BASE_DIR / "token_map.json"
LIVE_EQUITY_FILE = BASE_DIR / "live_equity_state.json"
LIVE_DAILY_STATE_FILE = BASE_DIR / "live_daily_state.json"
HDFC_ALL_IN_COST_RATE = 0.001542
HDFC_MASTER_CACHE = BASE_DIR / "hdfc_security_master.csv"
ENTRY_SLIPPAGE_PCT = 0.0005  # +0.05% max entry cap (protects 0.55%-0.75% early stops)
EXIT_SLIPPAGE_PCT = 0.002    # A limit order may remain open even with this buffer.
MAX_ENTRY_NOTIONAL = Decimal("100000")
# This release is paper-only. No timer, CLI flag or stored token can authorize real orders.
LIVE_ORDERS_APPROVED = False


def round_to_tick(price: float, tick_paise: int = 5) -> float:
    """Rounds price (in INR) to an exact multiple of tick_size (given in paise, e.g. 5 -> 0.05, 10 -> 0.10)."""
    step = Decimal(str(max(int(tick_paise), 1))) / Decimal("100")
    p = Decimal(str(price))
    rounded = (p / step).quantize(Decimal("1"), rounding=ROUND_HALF_UP) * step
    return float(rounded)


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
        decay_roi_1_peak_pct: float = 2.0,
        decay_roi_1_lock_pct: float = 1.2,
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
    ):
        if is_live and not LIVE_ORDERS_APPROVED:
            raise RuntimeError("Paper-only release. Live orders require a separate manual decision.")
        self.is_live = is_live
        self.reconciliation = None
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
        self.decay_roi_1_bars = decay_roi_1_bars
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
        self.min_remaining_loss_inr = round(self.max_daily_loss_inr * 0.30, 2)
        self.giveback_guard_inr = round(self.strategy_equity * (self.giveback_guard_pct / 100.0), 2)
        self.weak_breadth_exc_cushion_inr = round(self.strategy_equity * (self.weak_breadth_exc_min_cushion_pct / 100.0), 2)

        self.open_positions = {}
        self.trades_today = 0
        self.short_trades_today = 0
        self.max_short_trades_per_day = 2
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

    def _load_daily_state(self) -> None:
        today_str = now_ist().strftime("%Y-%m-%d")
        if not LIVE_DAILY_STATE_FILE.exists():
            return
        try:
            data = json.loads(LIVE_DAILY_STATE_FILE.read_text(encoding="utf-8"))
            if data.get("reconciliation") or data.get("open_positions"):
                raise RuntimeError("Reconcile open orders and positions in InvestRight before restarting.")
            if data.get("date") != today_str:
                return
            self.trades_today = int(data.get("trades_today", 0))
            self.short_trades_today = int(data.get("short_trades_today", 0))
            self.sl_today = int(data.get("sl_today", 0))
            self.realized_pnl_today = float(data.get("realized_pnl_today", 0.0))
            self.realized_net_today = float(data.get("realized_net_today", self.realized_pnl_today))
            self.traded_syms_today = set(data.get("traded_syms_today", []))
            self.halted_for_day = bool(data.get("halted_for_day", False)) or (
                (self.max_daily_loss_inr + self.realized_pnl_today) < self.min_remaining_loss_inr
                or self.sl_today >= self.max_sl_per_day
                or (self.daily_profit_lock_inr > 0 and self.realized_pnl_today >= self.daily_profit_lock_inr - 1.0)
            )
            print(f"[+] Restored {today_str} live state: Trades={self.trades_today}/{self.max_trades_per_day}, SL={self.sl_today}/{self.max_sl_per_day}, Realized=₹{self.realized_pnl_today:+,.2f}, Halted={self.halted_for_day}")
        except Exception as exc:
            raise RuntimeError("Unsafe live state. Check broker orders and holdings before restarting.") from exc

    def _save_daily_state(self) -> None:
        today_str = now_ist().strftime("%Y-%m-%d")
        tmp = LIVE_DAILY_STATE_FILE.with_suffix(".tmp")
        tmp.write_text(
            json.dumps({
                "date": today_str,
                "reconciliation": self.reconciliation,
                "open_positions": self.open_positions,
                "trades_today": self.trades_today,
                "short_trades_today": self.short_trades_today,
                "sl_today": self.sl_today,
                "realized_pnl_today": round(self.realized_pnl_today, 2),
                "realized_net_today": round(self.realized_net_today, 2),
                "halted_for_day": self.halted_for_day,
                "traded_syms_today": sorted(self.traded_syms_today),
            }),
            encoding="utf-8",
        )
        tmp.replace(LIVE_DAILY_STATE_FILE)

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
        tmp = LIVE_EQUITY_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        tmp.replace(LIVE_EQUITY_FILE)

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
                headers=get_auth_headers(),
                timeout=15,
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
                    tick_paise = int(float(row.get("tick_size") or 5))
                except ValueError:
                    tick_paise = 5
                if exch_id and sec_id:
                    mapping[exch_id] = {"security_id": sec_id, "tick_paise": tick_paise}

        print(f"[+] Mapped {len(mapping)} NSE EQUITY instruments to HDFC OMS security_ids.")
        return mapping

    def can_open_new_trade(self) -> tuple[bool, str]:
        if self.reconciliation:
            return False, "Reconcile order status in InvestRight."
        if self.daily_profit_lock_inr and self.realized_pnl_today >= self.daily_profit_lock_inr - 1.0:
            self.halted_for_day = True
            return False, f"Daily profit target reached (Realized P&L: ₹{self.realized_pnl_today:+,.2f} >= +₹{self.daily_profit_lock_inr:,.0f})"
        if self.sl_today >= self.max_sl_per_day:
            self.halted_for_day = True
            return False, f"2-Strike SL halt reached ({self.sl_today}/{self.max_sl_per_day} stop-losses, Realized: ₹{self.realized_pnl_today:+,.2f})"
        if self.halted_for_day or (self.max_daily_loss_inr + self.realized_pnl_today) < self.min_remaining_loss_inr:
            self.halted_for_day = True
            return False, f"Daily loss limit reached (Realized P&L: ₹{self.realized_pnl_today:+,.2f}, Cap: -₹{self.max_daily_loss_inr:,.0f})"
        if self.trades_today >= self.max_trades_per_day:
            return False, f"Daily trade cap reached ({self.trades_today}/{self.max_trades_per_day})"
        if len(self.open_positions) >= self.max_slots:
            return False, f"Active slot busy ({len(self.open_positions)}/{self.max_slots})"
        return True, "OK"

    def _send_order(self, security_id: str, side: str, quantity: int, limit_price: float, product: str = "DELIVERY") -> tuple[bool, str]:
        if not self.is_live or not LIVE_ORDERS_APPROVED or self.reconciliation:
            return False, "Order routing disabled or reconciliation pending"
        if product != "DELIVERY" or quantity <= 0 or not math.isfinite(limit_price) or limit_price <= 0:
            return False, "Unsupported order"
        if side == "BUY" and Decimal(str(limit_price)) * quantity > MAX_ENTRY_NOTIONAL:
            return False, "Entry exceeds maximum notional"
        try:
            headers = get_auth_headers()
        except PermissionError as e:
            return False, str(e)

        payload = {
            "exchange": "NSE",
            "instrument_segment": "EQUITY",
            "security_id": security_id,
            "transaction_type": side,
            "order_type": "LIMIT",
            "product": product,
            "quantity": int(quantity),
            "price": float(limit_price),
            "trigger_price": 0,
            "disclosed_quantity": 0,
            "validity": "DAY",
        }

        try:
            # Persist intent before network I/O. A timeout is not evidence of rejection.
            self.reconciliation = dict(security_id=security_id, side=side, quantity=quantity, price=limit_price)
            self._save_daily_state()
            resp = requests.post(
                ORDERS_ENDPOINT,
                params={"api_key": API_KEY},
                headers=headers,
                json=payload,
                timeout=10,
            )
            raw_text = resp.text.strip()
            try:
                res_data = resp.json() if raw_text else {}
            except ValueError:
                res_data = {}

            status_str = str(res_data.get("status", "")).lower()
            data_obj = res_data.get("data") if isinstance(res_data.get("data"), dict) else {}
            order_id = str(
                res_data.get("order_id")
                or res_data.get("orderId")
                or data_obj.get("order_id")
                or data_obj.get("orderId")
                or ""
            )

            if resp.status_code in (200, 201) and (status_str in ("success", "complete") or order_id):
                self.reconciliation["order_id"] = order_id
                self._save_daily_state()
                return True, (order_id or "SUBMITTED")
            err_msg = res_data.get("message") or res_data.get("error") or raw_text or "<empty body>"
            return False, f"HTTP {resp.status_code}: {err_msg}"
        except requests.exceptions.ReadTimeout:
            return False, "ReadTimeout — verify HDFC Order Book before retrying"
        except Exception as e:
            return False, str(e)

    def _log_exec_audit(self, symbol: str, side: str, sig_ltp: float, limit_px: float, actual_px: float, req_qty: int, filled_qty: int, fill_state: str, fill_note: str, sl_pct: float):
        try:
            import csv
            from datetime import datetime
            from pathlib import Path
            log_dir = BASE_DIR / "logs"
            log_dir.mkdir(exist_ok=True)
            csv_path = log_dir / "live_execution_audit.csv"
            write_hdr = not csv_path.exists()
            slip_bps = (((actual_px - sig_ltp) / sig_ltp) * 10000.0) if (sig_ltp > 0 and actual_px > 0) else 0.0
            with csv_path.open("a", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                if write_hdr:
                    w.writerow(["timestamp", "symbol", "side", "signal_ltp", "limit_px", "actual_px", "slippage_bps", "req_qty", "filled_qty", "fill_state", "fill_note", "sl_pct"])
                w.writerow([now_ist().strftime("%Y-%m-%d %H:%M:%S"), symbol, side, f"{sig_ltp:.2f}", f"{limit_px:.2f}", f"{actual_px:.2f}", f"{slip_bps:+.1f}", req_qty, filled_qty, fill_state, fill_note, f"{sl_pct:.2f}"])
        except Exception:
            pass

    def _cancel_order(self, order_id: str) -> tuple[bool, str]:
        if not self.is_live or not LIVE_ORDERS_APPROVED:
            return False, "Order routing disabled"
        try:
            headers = get_auth_headers()
            resp = requests.delete(
                f"{ORDERS_ENDPOINT}/{order_id}",
                params={"api_key": API_KEY},
                headers=headers,
                timeout=8,
            )
            return (200 <= resp.status_code < 300), f"HTTP {resp.status_code}: {resp.text[:120]}"
        except Exception as e:
            return False, f"Cancel err: {e}"

    def _poll_order_once(self, order_id: str) -> tuple[str, int, float, str]:
        headers = get_auth_headers()
        resp = requests.get(
            f"{ORDER_BOOK_ENDPOINT}/{order_id}",
            params={"api_key": API_KEY},
            headers=headers,
            timeout=8,
        )
        resp.raise_for_status()
        payload = resp.json()
        records = payload.get("data", payload)
        if isinstance(records, dict):
            records = [records]
        matches = [r for r in records if isinstance(r, dict)
                   and str(r.get("order_id") or r.get("orderId") or "") == str(order_id)]
        if len(matches) != 1:
            raise ValueError("Missing or ambiguous order ID in InvestRight response")
        rec = matches[0]
        status = str(rec.get("order_status") or rec.get("status") or "").upper()
        raw_quantity = next((rec[k] for k in ("filled_quantity", "filledQty", "traded_qty")
                             if k in rec and rec[k] is not None), None)
        quantity = Decimal(str(raw_quantity))
        if not quantity.is_finite() or quantity < 0 or quantity != int(quantity):
            raise ValueError("Invalid fill quantity")
        filled_qty = int(quantity)
        avg_px = next((float(rec[k]) for k in ("average_price", "avgPrice", "traded_price", "execution_price") if rec.get(k) not in (None, "", 0, "0", "0.0", "0.00") and float(rec[k]) > 0), 0.0)
        rej_reason = str(rec.get("rejection_reason") or rec.get("message") or status)
        return status, filled_qty, avg_px, rej_reason

    def _verify_order_fill(self, order_id, expected_qty, fallback_price=None, wait_sec=1.5,
                           cancel_on_timeout=False, max_wait_sec=12.0):
        """Only explicit terminal status + exact quantity + actual price confirms a full fill."""
        if not order_id or order_id == "SUBMITTED":
            return "UNKNOWN", 0, 0.0, "Missing order ID"
        polls = max(1, int(max_wait_sec / max(wait_sec, 0.5))) if cancel_on_timeout else 1
        qty, price = 0, 0.0
        try:
            for index in range(polls + int(cancel_on_timeout)):
                if index == polls:
                    self._cancel_order(order_id)
                time.sleep(wait_sec)
                status, qty, price, note = self._poll_order_once(order_id)
                status = status.strip().upper()
                terminal = status in {"CANCELLED", "CANCELED", "REJECTED"}
                if terminal and qty == 0:
                    return "REJECTED", 0, 0.0, note
                if status in {"COMPLETE", "COMPLETED", "EXECUTED", "TRADED", "FILLED"}:
                    if qty == expected_qty and price > 0 and math.isfinite(price):
                        return "FILLED", qty, price, status
                    break
                if terminal or status not in {"OPEN", "PENDING", "PARTIAL", "PARTIALLY FILLED", "PARTIALLY_FILLED"}:
                    break
            return "UNRESOLVED", qty, price, status
        except Exception as exc:
            return "UNKNOWN", qty, price, type(exc).__name__

    def _require_review(self, symbol, note):
        self.halted_for_day = True
        self.reconciliation = self.reconciliation or {}
        self.reconciliation.update(symbol=symbol, issue=note)
        self._save_daily_state()
        print(f"[!] {symbol} requires manual verification in InvestRight. Order routing halted.")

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
        symbol = alert.symbol
        if symbol in self.open_positions or symbol in self.traded_syms_today:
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
        is_short = bool(getattr(alert, "is_short_orl", False))
        is_exc_eff = bool(is_exc or getattr(alert, "is_exc", False))
        if is_short and self.short_trades_today >= self.max_short_trades_per_day:
            print(f"  --> [SKIPPED {symbol}: Max {self.max_short_trades_per_day} shorts/day reached]")
            return None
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
            eff_slot_amount = eff_slot_amount * self.weak_breadth_exc_slot_mult
        entry_side = "SELL" if is_short else "BUY"
        product_type = "INTRADAY" if is_short else "DELIVERY"
        slip_mult = (1.0 - ENTRY_SLIPPAGE_PCT) if is_short else (1.0 + ENTRY_SLIPPAGE_PCT)
        limit_price = round_to_tick(ltp * slip_mult, meta["tick_paise"])
        if is_short or not math.isfinite(limit_price) or limit_price <= 0:
            return None
        quantity = int(min(eff_slot_amount, float(MAX_ENTRY_NOTIONAL)) // limit_price)
        if quantity < 1:
            return None

        if not self.is_live:
            print(f"\n[SIMULATED LIVE] >> {entry_side} ({product_type}) {symbol} ({meta['security_id']}) | Qty: {quantity} @ Limit ₹{limit_price:.2f} (LTP ₹{ltp:.2f}) | SL: {pos_sl_pct:.2f}%\n")
            return None

        ok, info = self._send_order(meta["security_id"], entry_side, quantity, limit_price, product=product_type)
        if ok:
            fill_state, actual_qty, actual_px, fill_note = self._verify_order_fill(info, quantity, ltp, wait_sec=1.5, cancel_on_timeout=True, max_wait_sec=12.0)
            self._log_exec_audit(symbol, entry_side, ltp, limit_price, actual_px, quantity, actual_qty, fill_state, fill_note, pos_sl_pct)
            if fill_state == "REJECTED":
                self.reconciliation = None
                self._save_daily_state()
                print(f"\n[-] {entry_side} OrderID {info} NOT FILLED / CANCELLED ({fill_note}) — slot kept free.\n")
                return None

            if fill_state != "FILLED" or actual_qty != quantity:
                self._require_review(symbol, fill_state)
                return None
            self.trades_today += 1
            if is_short:
                self.short_trades_today += 1
            self.traded_syms_today.add(symbol)
            self.open_positions[symbol] = {
                "entry_price": actual_px,
                "peak_price": max(actual_px, ltp),
                "trough_price": min(actual_px, ltp),
                "quantity": actual_qty,
                "order_id": info,
                "last_price": ltp,
                "security_id": meta["security_id"],
                "tick_paise": meta["tick_paise"],
                "stop_loss_pct": pos_sl_pct,
                "trail_drop_pct": pos_tr_drop,
                "bars_held": 0,
                "closing": False,
                "is_early_gap": is_early_gap,
                "is_pm_wash": is_pm_wash,
                "is_short": is_short,
                "is_exc": is_exc_eff,
            }
            self.reconciliation = None
            self._save_daily_state()
            lbl_side = "LIVE SHORT" if is_short else "LIVE BUY"
            print(
                f"\n[{lbl_side} #{self.trades_today}/{self.max_trades_per_day}] >> {symbol} ({meta['security_id']}) | Qty: {actual_qty} "
                f"| Fill: ₹{actual_px:.2f} (Limit ₹{limit_price:.2f}) | SL: {pos_sl_pct:.2f}% | OrderID: {info} ({fill_state})\n"
            )
            return self.open_positions[symbol]
        else:
            self._require_review(symbol, "Unconfirmed entry submission")

    def _exit_position(self, symbol: str, current_price: float, reason: str):
        pos = self.open_positions.get(symbol)
        if self.reconciliation or not pos or pos.get("closing"):
            return
        pos["closing"] = True
        is_short = bool(pos.get("is_short", False))
        exit_side = "BUY" if is_short else "SELL"
        product_type = "INTRADAY" if is_short else "DELIVERY"
        exit_mult = (1.0 + EXIT_SLIPPAGE_PCT) if is_short else (1.0 - EXIT_SLIPPAGE_PCT)
        limit_price = round_to_tick(current_price * exit_mult, pos["tick_paise"])
        pnl = ((pos["entry_price"] - current_price) if is_short else (current_price - pos["entry_price"])) * pos["quantity"]
        ret_pct = (((pos["entry_price"] - current_price) if is_short else (current_price - pos["entry_price"])) / pos["entry_price"]) * 100.0

        if not self.is_live:
            prev_net_today = self.realized_net_today
            self.realized_pnl_today += pnl
            est_fee = ((pos["entry_price"] + current_price) * pos["quantity"]) * (HDFC_ALL_IN_COST_RATE / 2.0)
            self.realized_net_today += (pnl - est_fee)
            self._record_trade_equity(pnl - est_fee)
            if "SL" in str(reason):
                self.sl_today += 1
                if self.sl_today >= self.max_sl_per_day:
                    self.halted_for_day = True
                if pos.get("is_exc") or (self.giveback_guard_inr > 0 and prev_net_today >= self.giveback_guard_inr):
                    self.halted_for_day = True
            if (self.max_daily_loss_inr + self.realized_pnl_today) < self.min_remaining_loss_inr or (self.daily_profit_lock_inr and self.realized_pnl_today >= self.daily_profit_lock_inr - 1.0):
                self.halted_for_day = True
            self.open_positions.pop(symbol, None)
            self._save_daily_state()
            print(f"\n[SIMULATED EXIT - {reason}] >> {exit_side} {symbol} | Est P&L: ₹{pnl:+,.2f} ({ret_pct:+.2f}%) | Day Realized: ₹{self.realized_pnl_today:+,.2f}\n")
            return

        ok, info = self._send_order(pos["security_id"], exit_side, pos["quantity"], limit_price, product=product_type)
        if ok:
            fill_state, filled_qty, actual_exit_px, fill_note = self._verify_order_fill(info, pos["quantity"], current_price, wait_sec=1.0)
            if fill_state != "FILLED" or filled_qty != pos["quantity"]:
                # Keep the original position frozen until actual residual holdings are reconciled.
                pos["reported_exit_qty"] = filled_qty
                pos["exit_order_id"] = info
                self._require_review(symbol, fill_state)
                return
            self.reconciliation = None
            if actual_exit_px > 0:
                pnl = ((pos["entry_price"] - actual_exit_px) if is_short else (actual_exit_px - pos["entry_price"])) * pos["quantity"]
                ret_pct = (((pos["entry_price"] - actual_exit_px) if is_short else (actual_exit_px - pos["entry_price"])) / pos["entry_price"]) * 100.0

            prev_net_today = self.realized_net_today
            self.realized_pnl_today += pnl
            exit_px_eff = actual_exit_px if actual_exit_px > 0 else current_price
            est_fee = ((pos["entry_price"] + exit_px_eff) * pos["quantity"]) * (HDFC_ALL_IN_COST_RATE / 2.0)
            self.realized_net_today += (pnl - est_fee)
            self._record_trade_equity(pnl - est_fee)
            if "SL" in str(reason):
                self.sl_today += 1
                if self.sl_today >= self.max_sl_per_day:
                    self.halted_for_day = True
                if pos.get("is_exc") or (self.giveback_guard_inr > 0 and prev_net_today >= self.giveback_guard_inr):
                    self.halted_for_day = True
            if (self.max_daily_loss_inr + self.realized_pnl_today) < self.min_remaining_loss_inr or (self.daily_profit_lock_inr and self.realized_pnl_today >= self.daily_profit_lock_inr - 1.0):
                self.halted_for_day = True
            self.open_positions.pop(symbol, None)
            self._save_daily_state()
            halt_msg = ""
            if self.halted_for_day:
                if self.daily_profit_lock_inr and self.realized_pnl_today >= self.daily_profit_lock_inr - 1.0:
                    halt_msg = f" | [!!] DAILY PROFIT LOCK HIT (+₹{self.daily_profit_lock_inr:,.0f}) — TRADING HALTED FOR TODAY"
                elif self.sl_today >= self.max_sl_per_day:
                    halt_msg = f" | [!!] 2-STRIKE SL HALT ({self.sl_today}/{self.max_sl_per_day} SLs) — TRADING HALTED FOR TODAY"
                elif pos.get("is_exc") and "SL" in str(reason):
                    halt_msg = " | [!!] [EXC] 1-STRIKE SL HALT — CUSHION PROTECTED, TRADING HALTED FOR TODAY"
                elif self.giveback_guard_inr > 0 and "SL" in str(reason) and prev_net_today >= self.giveback_guard_inr:
                    halt_msg = f" | [!!] GIVEBACK GUARD HIT (Prior Net ₹{prev_net_today:+,.2f} >= +₹{self.giveback_guard_inr:,.0f}) — TRADING HALTED FOR TODAY"
                else:
                    halt_msg = f" | [!!] DAILY LOSS LIMIT HIT (Realized ₹{self.realized_pnl_today:+,.2f}) — TRADING HALTED FOR TODAY"
            exit_lbl = "LIVE COVER" if is_short else "LIVE SELL"
            print(
                f"\n[{exit_lbl} - {reason}] >> {symbol} ({pos['security_id']}) | Qty: {pos['quantity']} "
                f"| Fill: ₹{actual_exit_px:.2f} (Limit ₹{limit_price:.2f}) | P&L: ₹{pnl:+,.2f} ({ret_pct:+.2f}%) "
                f"| Day Realized: ₹{self.realized_pnl_today:+,.2f} | OrderID: {info} ({fill_state}){halt_msg}\n"
            )
        else:
            self._require_review(symbol, "Unconfirmed exit submission")

    def update_price(self, symbol: str, current_price: float, timestamp: str, is_bar_close: bool = True):
        pos = self.open_positions.get(symbol)
        if not pos or current_price <= 0:
            return
        pos["last_price"] = current_price
        is_short = bool(pos.get("is_short", False))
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

        # 1b. ATR-Normalized Stop-Loss (evaluated before daily cap)
        if pos_sl_pct and current_price <= entry_px * (1.0 - pos_sl_pct / 100.0):
            self._exit_position(symbol, current_price, f"{'WASH_SL' if pos.get('is_pm_wash') else ('GAP_SL' if pos.get('is_early_gap') else 'ATR_SL')}(-{pos_sl_pct:.2f}%)")
            return

        # 1c. -₹1,500 Hard Daily Loss Cap (tick-level MTM + realized)
        if self.max_daily_loss_inr and total_day_pnl <= -self.max_daily_loss_inr:
            self._exit_position(symbol, current_price, f"MAX_LOSS(-₹{self.max_daily_loss_inr:,.0f})")
            return

        # 1c-gap. 09:16 Gap-and-Go Trend-Ride Exits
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

        if is_bar_close:
            pos["bars_held"] = pos.get("bars_held", 0) + 1
        bars_held = pos.get("bars_held", 0)

        # 1d-1. Tier-1 Cost-Free Lock
        if self.tier1_be_activate_pct and peak_px >= entry_px * (1.0 + self.tier1_be_activate_pct / 100.0):
            if current_price <= entry_px * (1.0 + self.tier1_be_lock_pct / 100.0):
                self._exit_position(symbol, current_price, f"TIER1_BE(pk+{self.tier1_be_activate_pct}%)")
                return

        # 1d. Breakeven Lock (+0.35% fee-safe floor once trade reaches +2.0% peak)
        if self.breakeven_activate_pct and peak_px >= entry_px * (1.0 + self.breakeven_activate_pct / 100.0):
            if current_price <= entry_px * 1.0035:
                self._exit_position(symbol, current_price, f"BREAKEVEN_LOCK(pk+{self.breakeven_activate_pct}%)")
                return

        # 1e. Time-Decay ROI Locks
        if self.decay_roi_1_bars and bars_held >= self.decay_roi_1_bars and peak_px >= entry_px * (1.0 + self.decay_roi_1_peak_pct / 100.0):
            if self.decay_roi_1_peak_frac > 0 and peak_px >= entry_px * 1.025:
                lock_pct = max(self.decay_roi_1_lock_pct, (((peak_px - entry_px) / entry_px) * 100.0) * self.decay_roi_1_peak_frac)
                if current_price <= entry_px * (1.0 + lock_pct / 100.0):
                    self._exit_position(symbol, current_price, f"DYN_DECAY_{self.decay_roi_1_bars}M(+{lock_pct:.1f}%)")
                    return
            elif current_price <= entry_px * (1.0 + self.decay_roi_1_lock_pct / 100.0):
                self._exit_position(symbol, current_price, f"DECAY_{self.decay_roi_1_bars}M(+{self.decay_roi_1_lock_pct:.1f}%)")
                return
        if self.decay_roi_2_bars and bars_held >= self.decay_roi_2_bars and peak_px >= entry_px * (1.0 + self.decay_roi_2_peak_pct / 100.0):
            if current_price <= entry_px * (1.0 + self.decay_roi_2_lock_pct / 100.0):
                self._exit_position(symbol, current_price, f"DECAY_90M(+{self.decay_roi_2_lock_pct:.1f}%)")
                return

        # 1f. Per-Trade Take-Profit & Daily Profit Lock (standard [VOL]/[TOP] longs only)
        if self.per_trade_tp_pct and current_price >= entry_px * (1.0 + self.per_trade_tp_pct / 100.0):
            self._exit_position(symbol, current_price, f"TP(+{self.per_trade_tp_pct:.1f}%)")
            return
        if self.daily_profit_lock_inr and total_day_pnl >= self.daily_profit_lock_inr:
            self._exit_position(symbol, current_price, f"PROFIT_LOCK(+₹{self.daily_profit_lock_inr:,.0f})")
            return

        # 2. ATR-Normalized Trailing Profit Lock
        if self.trail_activate_pct and peak_px >= entry_px * (1.0 + self.trail_activate_pct / 100.0):
            eff_tr_drop = self.progressive_trail_drop_pct if (self.progressive_trail_activate_pct and peak_px >= entry_px * (1.0 + self.progressive_trail_activate_pct / 100.0)) else pos_tr_drop
            if current_price <= peak_px * (1.0 - eff_tr_drop / 100.0):
                pk_pct = ((peak_px - entry_px) / entry_px) * 100.0
                self._exit_position(symbol, current_price, f"ATR_TRAIL(pk+{pk_pct:.1f}%)")
                return

        # 3. DOA Stall Exit & Time Stop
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
            px = float(current_prices.get(sym) or pos.get("last_price") or pos["entry_price"])
            self._exit_position(sym, px, reason)
