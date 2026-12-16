import csv
import io
import json
import pickle
import threading
from datetime import timedelta
from pathlib import Path

import requests
from config import API_KEY, BASE_DIR, BASE_URL, get_auth_headers, now_ist

TOKEN_MAP_FILE = BASE_DIR / "token_map.json"
HDFC_MASTER_CACHE = BASE_DIR / "hdfc_security_master.csv"
HDFC_HIST_CACHE = BASE_DIR / "hdfc_history_cache.pkl"
MASTER_ENDPOINT = f"{BASE_URL}/security-master"

_LOCK = threading.Lock()
_LIVE_STORE: dict[str, dict[str, dict]] = {}
_DIRTY = False


def _compute_nse_vwap_close(prior_bars: list[dict]) -> float:
    """Computes NSE 15:00-15:30 IST closing-window VWAP from prior session 1m bars (fallback: last close)."""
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
        if not ts.startswith(prev_date) or " " not in ts:
            continue
        t_hm = ts.split(" ")[1][:5]
        if "15:00" <= t_hm <= "15:30":
            c = float(b.get("close", 0.0))
            h = float(b.get("high", c))
            l = float(b.get("low", c))
            v = int(b.get("volume", 0))
            if c > 0 and v > 0:
                pv_sum += ((h + l + c) / 3.0) * v
                vol_sum += v
    return round(pv_sum / vol_sum, 2) if vol_sum > 0 else last_close


def _load_hdfc_master_rows(force_refresh: bool = False) -> list[dict]:
    """Loads today's HDFC Security Master CSV from HDFC Open API (/oapi/v1/security-master)."""
    today_str = now_ist().strftime("%Y-%m-%d")
    csv_text = ""

    if not force_refresh and HDFC_MASTER_CACHE.exists():
        mtime_str = now_ist().fromtimestamp(HDFC_MASTER_CACHE.stat().st_mtime, tz=now_ist().tzinfo).strftime("%Y-%m-%d")
        if mtime_str == today_str:
            csv_text = HDFC_MASTER_CACHE.read_text(encoding="utf-8", errors="ignore")

    if not csv_text:
        print("[*] Fetching NSE Security Master from HDFC Open API...")
        resp = requests.get(
            MASTER_ENDPOINT,
            params={"api_key": API_KEY},
            headers=get_auth_headers(),
            timeout=15,
        )
        resp.raise_for_status()
        csv_text = resp.text
        HDFC_MASTER_CACHE.write_text(csv_text, encoding="utf-8")

    return list(csv.DictReader(io.StringIO(csv_text)))


def get_hdfc_official_prev_closes(symbols: list[str], force_refresh: bool = False) -> dict[str, float]:
    """Returns official NSE previous close prices from HDFC Security Master for all mapped symbols."""
    if not TOKEN_MAP_FILE.exists():
        raise FileNotFoundError("token_map.json not found. Run token_resolver.py first.")
    sym_to_exch = json.loads(TOKEN_MAP_FILE.read_text(encoding="utf-8"))

    exch_to_close = {}
    for row in _load_hdfc_master_rows(force_refresh=force_refresh):
        if (row.get("exchange") or "").strip() == "NSE" and (row.get("instrument_segment") or "").strip() == "EQUITY":
            exch_id = str(row.get("exch_security_id") or "").strip()
            try:
                cp = float(row.get("close_price") or 0.0)
            except ValueError:
                cp = 0.0
            if exch_id and cp > 0:
                exch_to_close[exch_id] = cp

    out = {}
    for sym in symbols:
        exch_id = str(sym_to_exch.get(sym) or "").strip()
        if exch_id in exch_to_close:
            out[sym] = exch_to_close[exch_id]
    return out


def _load_local_bar_store() -> dict[str, dict[str, dict]]:
    """Loads persisted HDFC 1m candles from hdfc_history_cache.pkl."""
    store: dict[str, dict[str, dict]] = {}
    if not HDFC_HIST_CACHE.exists():
        return store
    try:
        raw = pickle.loads(HDFC_HIST_CACHE.read_bytes())
    except Exception:
        return store
    if not isinstance(raw, dict):
        return store
    for sym, bars in raw.items():
        if not isinstance(bars, list):
            continue
        s_map = store.setdefault(sym, {})
        for b in bars:
            if isinstance(b, dict) and "timestamp" in b:
                s_map[str(b["timestamp"])] = b
    return store


def append_live_bars(symbol: str, bars: list[dict]) -> None:
    """Records completed HDFC WebSocket 1-minute candles into the local HDFC store."""
    global _DIRTY
    if not bars:
        return
    with _LOCK:
        s_map = _LIVE_STORE.setdefault(symbol, {})
        for b in bars:
            ts = str(b.get("timestamp") or "")
            if ts:
                s_map[ts] = {
                    "timestamp": ts,
                    "open": float(b["open"]),
                    "high": float(b["high"]),
                    "low": float(b["low"]),
                    "close": float(b["close"]),
                    "volume": int(b.get("volume", 0)),
                }
                _DIRTY = True


def flush_hdfc_cache(keep_days: int = 90) -> None:
    """Persists accumulated HDFC WebSocket 1m bars to hdfc_history_cache.pkl."""
    global _DIRTY
    with _LOCK:
        if not _DIRTY or not _LIVE_STORE:
            return
        cutoff_str = (now_ist() - timedelta(days=keep_days)).strftime("%Y-%m-%d")
        trimmed: dict[str, list[dict]] = {}
        for sym, s_map in _LIVE_STORE.items():
            keys = sorted(k for k in s_map.keys() if k >= cutoff_str)
            if keys:
                trimmed[sym] = [s_map[k] for k in keys]
        HDFC_HIST_CACHE.write_bytes(pickle.dumps(trimmed))
        _DIRTY = False


def load_hdfc_backtest_data(symbols: list[str] | None = None, refresh_from_hdfc: bool = False) -> dict[str, list[dict]]:
    """
    Loads the pure-HDFC 1m bar archive for backtesting.
    When refresh_from_hdfc=True, syncs fresh Security Master & official closes from HDFC Open API.
    """
    store = _load_local_bar_store()
    if not store:
        raise FileNotFoundError(
            "hdfc_history_cache.pkl not found or empty. Run stream_tracker.py during market hours to capture HDFC 1m bars."
        )

    target_syms = symbols if symbols else sorted(store.keys())
    official_closes = {}
    if refresh_from_hdfc:
        official_closes = get_hdfc_official_prev_closes(target_syms, force_refresh=True)
        print(f"[+] Synced {len(official_closes)}/{len(target_syms)} official NSE closes from HDFC Open API.")

    today_str = now_ist().strftime("%Y-%m-%d")
    data: dict[str, list[dict]] = {}
    for sym in target_syms:
        s_map = store.get(sym, {})
        if not s_map:
            continue
        bars = [s_map[k] for k in sorted(s_map.keys())]
        if official_closes.get(sym, 0.0) > 0:
            prior_idx = [i for i, b in enumerate(bars) if str(b.get("timestamp", "")) < today_str]
            if prior_idx:
                last_b = dict(bars[prior_idx[-1]])
                last_b["nse_prev_close"] = official_closes[sym]
                bars[prior_idx[-1]] = last_b
        data[sym] = bars

    print(f"[*] Loaded pure-HDFC historical archive ({len(data)} symbols) from {HDFC_HIST_CACHE.name}.", flush=True)
    return data


def preload_intraday_history(
    symbols: list[str],
    period: str = "5d",
    interval: str = "1m",
    max_workers: int = 10,
) -> dict[str, list[dict]]:
    """
    Pure-HDFC live warm-up loader:
      1. Fetches official NSE previous closes from HDFC Security Master (/oapi/v1/security-master).
      2. Loads local HDFC 1m bar history for 20-bar RVOL & 14-bar ATR lookback.
      3. Anchors prior-session close to HDFC's official close_price.
    """
    global _LIVE_STORE
    today_dt = now_ist()
    today_str = today_dt.strftime("%Y-%m-%d")
    prev_anchor_ts = (today_dt - timedelta(days=1)).strftime("%Y-%m-%d 15:29:00")

    print(f"[*] Loading official prev_close & 1m baseline from HDFC Open API ({len(symbols)} stocks)...")
    official_closes = get_hdfc_official_prev_closes(symbols)

    with _LOCK:
        if not _LIVE_STORE:
            _LIVE_STORE = _load_local_bar_store()

        from datetime import date as _date
        max_local_gap = 3 if today_dt.weekday() == 0 else 1
        diffs = []
        fresh_local_syms = set()
        for sym in symbols:
            s_map = _LIVE_STORE.get(sym, {})
            if not s_map:
                continue
            p_keys = [k for k in sorted(s_map.keys()) if str(k) < today_str]
            if not p_keys:
                continue
            last_k = str(p_keys[-1])
            try:
                p_date_s, p_time_s = last_k.split(" ")[:2]
                p_dt = _date.fromisoformat(p_date_s)
                if (today_dt.date() - p_dt).days <= max_local_gap and p_time_s >= "15:15:00":
                    fresh_local_syms.add(sym)
                    local_c = float(s_map[last_k].get("close", 0.0))
                    off_c = float(official_closes.get(sym, 0.0))
                    if local_c > 0 and off_c > 0:
                        diffs.append(abs(off_c - local_c) / local_c)
            except Exception:
                continue

        med_diff = sorted(diffs)[len(diffs) // 2] if diffs else 0.0
        large_mismatch = (sum(1 for x in diffs if x > 0.015) / len(diffs)) if diffs else 0.0
        master_is_stale = (len(diffs) >= 3 and (med_diff > 0.006 or large_mismatch > 0.15))
        if master_is_stale:
            print(
                f"[!] HDFC Security Master close_price is STALE (median diff {med_diff:.2%}, "
                f"{large_mismatch:.0%} stocks >1.5% off yesterday's 15:15+ close) — using NSE 15:00-15:30 VWAP fallback."
            )

        history: dict[str, list[dict]] = {}
        for sym in symbols:
            s_map = _LIVE_STORE.get(sym, {})
            bars = [s_map[k] for k in sorted(s_map.keys())]
            prior = [b for b in bars if str(b.get("timestamp", "")) < today_str]
            today_bars = [b for b in bars if str(b.get("timestamp", "")).startswith(today_str)]

            hdfc_prev_c = official_closes.get(sym, 0.0)
            if prior:
                local_c = float(prior[-1].get("close", 0.0))
                allow_override = (
                    hdfc_prev_c > 0
                    and (not master_is_stale)
                    and (sym not in fresh_local_syms or (local_c > 0 and abs(hdfc_prev_c - local_c) / local_c <= 0.025))
                )
                nse_pc = hdfc_prev_c if allow_override else _compute_nse_vwap_close(prior)
                last_b = dict(prior[-1])
                last_b["nse_prev_close"] = nse_pc
                prior[-1] = last_b
            elif hdfc_prev_c > 0:
                prior = [{
                    "timestamp": prev_anchor_ts,
                    "open": hdfc_prev_c,
                    "high": hdfc_prev_c,
                    "low": hdfc_prev_c,
                    "close": hdfc_prev_c,
                    "nse_prev_close": hdfc_prev_c,
                    "volume": 0,
                }]

            combined = prior[-250:] + today_bars
            if combined:
                history[sym] = combined

    print(f"[+] HDFC warm-up complete: {len(official_closes)}/{len(symbols)} official prev_closes | {len(history)} symbols ready.")
    return history


def backfill_missing_intraday_bars(symbols: list[str], target_date: str | None = None, max_workers: int = 12) -> int:
    """Fills missing 1-minute intraday bars (e.g. after an early stop) without overwriting recorded HDFC bars."""
    from concurrent.futures import ThreadPoolExecutor, as_completed
    from datetime import datetime, timezone

    global _LIVE_STORE
    ist_tz = timezone(timedelta(hours=5, minutes=30))
    day_str = target_date or now_ist().strftime("%Y-%m-%d")

    with _LOCK:
        if not _LIVE_STORE:
            _LIVE_STORE = _load_local_bar_store()

    def _fetch_sym(sym: str) -> tuple[str, list[dict]]:
        existing = _LIVE_STORE.get(sym, {})
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{sym}.NS"
        try:
            r = requests.get(
                url,
                params={"interval": "1m", "range": "5d"},
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=10,
            )
            if r.status_code != 200:
                return sym, []
            res = (r.json().get("chart", {}).get("result") or [None])[0]
            if not res:
                return sym, []
            timestamps = res.get("timestamp") or []
            quote = (res.get("indicators", {}).get("quote") or [{}])[0]
            opens, highs, lows, closes, vols = (
                quote.get("open") or [],
                quote.get("high") or [],
                quote.get("low") or [],
                quote.get("close") or [],
                quote.get("volume") or [],
            )
            missing = []
            for idx, epoch in enumerate(timestamps):
                dt_ist = datetime.fromtimestamp(int(epoch), tz=ist_tz)
                if dt_ist.strftime("%Y-%m-%d") != day_str:
                    continue
                hm = dt_ist.hour * 60 + dt_ist.minute
                if not (9 * 60 + 15 <= hm <= 15 * 60 + 29):
                    continue
                ts_str = dt_ist.strftime("%Y-%m-%d %H:%M:00")
                if ts_str in existing:
                    continue
                o_v, h_v, l_v, c_v = opens[idx], highs[idx], lows[idx], closes[idx]
                if None in (o_v, h_v, l_v, c_v) or float(c_v) <= 0:
                    continue
                v_v = int(vols[idx] or 0)
                missing.append({
                    "timestamp": ts_str,
                    "open": float(o_v),
                    "high": float(h_v),
                    "low": float(l_v),
                    "close": float(c_v),
                    "volume": v_v,
                })
            return sym, missing
        except Exception:
            return sym, []

    print(f"[*] Backfilling missing {day_str} 1-minute bars across {len(symbols)} stocks...")
    added_bars = 0
    syms_updated = 0
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = [pool.submit(_fetch_sym, s) for s in symbols]
        for fut in as_completed(futures):
            sym, new_bars = fut.result()
            if new_bars:
                append_live_bars(sym, new_bars)
                added_bars += len(new_bars)
                syms_updated += 1

    flush_hdfc_cache()
    print(f"[+] Backfilled {added_bars:,} missing 1m bars across {syms_updated} symbols for {day_str}.")
    return added_bars
