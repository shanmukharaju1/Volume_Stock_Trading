import csv
import io
import json
import math
import pickle
import threading
from datetime import datetime, timedelta
from pathlib import Path

import requests
from config import API_KEY, BASE_DIR, BASE_URL, get_auth_headers, now_ist

TOKEN_MAP_FILE = BASE_DIR / "token_map.json"
HDFC_MASTER_CACHE = BASE_DIR / "hdfc_security_master.csv"
HDFC_HIST_CACHE = BASE_DIR / "hdfc_history_cache.pkl"
SOURCE = "HDFC_INVESTRIGHT_WS"
MASTER_ENDPOINT = f"{BASE_URL}/security-master"

_LOCK = threading.Lock()
_PENDING: list[tuple[str, dict]] = []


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


def _read_pkl_store(cache_path: Path = HDFC_HIST_CACHE) -> dict[str, list[dict]]:
    if not cache_path.exists():
        return {}
    try:
        with open(cache_path, "rb") as f:
            data = pickle.load(f)
    except (pickle.UnpicklingError, EOFError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _write_pkl_store(store: dict[str, list[dict]], cache_path: Path = HDFC_HIST_CACHE) -> None:
    tmp_path = cache_path.with_suffix(".pkl.tmp")
    with open(tmp_path, "wb") as f:
        pickle.dump(store, f, protocol=pickle.HIGHEST_PROTOCOL)
    tmp_path.replace(cache_path)


def _load_local_bar_store(since: str = "") -> dict[str, dict[str, dict]]:
    """Load bar history from hdfc_history_cache.pkl keyed by symbol -> timestamp -> bar."""
    raw = _read_pkl_store(HDFC_HIST_CACHE)
    store: dict[str, dict[str, dict]] = {}
    for sym, bars in raw.items():
        if not isinstance(bars, list):
            continue
        for b in bars:
            stamp = str(b.get("timestamp", ""))
            if not stamp or (since and stamp < since):
                continue
            if int(b.get("ticks", 1)) <= 0:
                continue
            store.setdefault(sym, {})[stamp] = dict(b)
    return store


def append_live_bars(symbol: str, bars: list[dict]) -> None:
    """Queue completed 1m bars emitted by the candle builder for pickle persistence."""
    if not bars:
        return
    clean_items: list[tuple[str, dict]] = []
    for b in bars:
        if b.get("source") != SOURCE or int(b.get("ticks", 0)) <= 0:
            raise ValueError("Missing InvestRight quote provenance")
        stamp = str(b["timestamp"])
        dt = datetime.fromisoformat(stamp)
        if stamp != dt.strftime("%Y-%m-%d %H:%M:00") or not "09:15" <= stamp[11:16] <= "15:29":
            raise ValueError(f"Invalid regular-session minute {stamp}")
        prices = [float(b[k]) for k in ("open", "high", "low", "close")]
        if not all(math.isfinite(v) and v > 0 for v in prices) or prices[1] != max(prices) or prices[2] != min(prices):
            raise ValueError(f"Invalid OHLC for {symbol} {stamp}")
        vol = int(b.get("volume", 0))
        if vol < 0:
            raise ValueError("Negative volume")
        item = dict(b)
        item["open"], item["high"], item["low"], item["close"] = prices
        item["volume"] = vol
        item["ticks"] = max(int(b.get("ticks", 1)), 1)
        clean_items.append((symbol, item))
    with _LOCK:
        _PENDING.extend(clean_items)


def flush_hdfc_cache() -> None:
    """Merge queued 1m bars atomically into HDFC_HIST_CACHE (.pkl)."""
    with _LOCK:
        if not _PENDING:
            return
        pending = list(_PENDING)
        _PENDING.clear()

    try:
        store = _read_pkl_store(HDFC_HIST_CACHE)
        by_sym: dict[str, dict[str, dict]] = {}
        for sym, bars in store.items():
            if isinstance(bars, list):
                by_sym[sym] = {str(b.get("timestamp", "")): dict(b) for b in bars if b.get("timestamp")}
        for sym, item in pending:
            ts = str(item["timestamp"])
            by_sym.setdefault(sym, {}).setdefault(ts, item)
        merged = {
            sym: [ts_map[k] for k in sorted(ts_map.keys())]
            for sym, ts_map in by_sym.items()
        }
        _write_pkl_store(merged, HDFC_HIST_CACHE)
    except Exception:
        with _LOCK:
            _PENDING[:0] = pending
        raise


def report_coverage(symbols, day=None):
    """Report observed regular-session minutes from HDFC_HIST_CACHE (.pkl)."""
    raw = _read_pkl_store(HDFC_HIST_CACHE)
    wanted = set(symbols)
    counts: dict[str, list[tuple[int, str]]] = {}
    for sym, bars in raw.items():
        if sym not in wanted or not isinstance(bars, list):
            continue
        per_day: dict[str, list[str]] = {}
        for b in bars:
            stamp = str(b.get("timestamp", ""))
            if len(stamp) < 16:
                continue
            d = stamp[:10]
            hm = stamp[11:16]
            if not ("09:15" <= hm <= "15:29"):
                continue
            if day and d != day:
                continue
            per_day.setdefault(d, []).append(hm)
        for d, hms in per_day.items():
            counts.setdefault(d, []).append((len(hms), max(hms)))
    if day:
        counts.setdefault(day, [])
    if not counts:
        print("No cached minutes found in hdfc_history_cache.pkl.")
    for d, rows in sorted(counts.items()):
        print(f"{d}  Pickle Cache 1m  symbols {len(rows)}/{len(wanted)}  "
              f"full 375 {sum(n == 375 for n, _ in rows)}  "
              f"15:29 {sum(t == '15:29' for _, t in rows)}  "
              f"observed {sum(n for n, _ in rows):,}/{len(wanted)*375:,}")


def load_hdfc_backtest_data(symbols: list[str] | None = None, refresh_from_hdfc: bool = False) -> dict[str, list[dict]]:
    """Loads 1m bar archive from HDFC_HIST_CACHE (.pkl) for backtesting."""
    raw = _read_pkl_store(HDFC_HIST_CACHE)
    if not raw:
        raise SystemExit(
            f"No historical bar data found in {HDFC_HIST_CACHE}. "
            "Run `python stream_tracker.py --record-only` to record live ticks."
        )

    target_syms = symbols if symbols else sorted(raw.keys())
    official_closes = {}
    if refresh_from_hdfc:
        official_closes = get_hdfc_official_prev_closes(target_syms, force_refresh=True)
        print(f"[+] Synced {len(official_closes)}/{len(target_syms)} official NSE closes from HDFC Open API.")

    today_str = now_ist().strftime("%Y-%m-%d")
    data: dict[str, list[dict]] = {}
    for sym in target_syms:
        bars_raw = raw.get(sym, [])
        if not isinstance(bars_raw, list) or not bars_raw:
            continue
        bars = sorted([dict(b) for b in bars_raw if b.get("timestamp")], key=lambda x: str(x["timestamp"]))
        if official_closes.get(sym, 0.0) > 0:
            prior_idx = [i for i, b in enumerate(bars) if str(b.get("timestamp", "")) < today_str]
            if prior_idx:
                last_b = dict(bars[prior_idx[-1]])
                last_b["nse_prev_close"] = official_closes[sym]
                bars[prior_idx[-1]] = last_b
        data[sym] = bars

    print(f"[*] Loaded historical archive ({len(data)} symbols) from {HDFC_HIST_CACHE.name}.", flush=True)
    return data


def preload_intraday_history(
    symbols: list[str],
    period: str = "5d",
    interval: str = "1m",
    max_workers: int = 10,
    previous_closes: dict | None = None,
) -> dict[str, list[dict]]:
    """
    Live warm-up loader using HDFC Security Master prev_close + hdfc_history_cache.pkl bars.
    """
    today_dt = now_ist()
    today_str = today_dt.strftime("%Y-%m-%d")

    print(f"[*] Loading official prev_close & 1m baseline from HDFC Open API ({len(symbols)} stocks)...")
    official_closes = get_hdfc_official_prev_closes(symbols)
    recent = _load_local_bar_store((today_dt - timedelta(days=14)).date().isoformat())

    from datetime import date as _date
    max_local_gap = 3 if today_dt.weekday() == 0 else 1
    diffs = []
    fresh_local_syms = set()
    for sym in symbols:
        s_map = recent.get(sym, {})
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
        s_map = recent.get(sym, {})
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
        if previous_closes is not None and hdfc_prev_c > 0:
            previous_closes[sym] = hdfc_prev_c

        combined = prior[-250:] + today_bars
        if combined:
            history[sym] = combined

    print(f"[+] HDFC warm-up complete: {len(official_closes)}/{len(symbols)} official prev_closes | {len(history)} symbols ready.")
    return history
