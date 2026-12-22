"""Causal prior-session exhaustion filter (prev-day OC & 2-session close-to-close)."""
import math

_STORE_CACHE: dict = {"key": None, "dates": [], "daily": {}}
_DAY_CACHE: dict = {"key": None, "map": {}}


def build_daily_ohlc(bar_store: dict) -> tuple[list[str], dict[str, dict[str, tuple[float, float]]]]:
    """Single-pass daily (first_open, last_close) summary keyed by [date][symbol], clamped 09:15:00..15:29:59."""
    bounds: dict[str, dict[str, list]] = {}
    for sym, bars in bar_store.items():
        if not bars:
            continue
        for b in bars:
            if not b:
                continue
            ts = str(b.get("timestamp", ""))
            ts_norm = ts.replace("T", " ", 1)
            if " " not in ts_norm:
                continue
            d, tm = ts_norm.split(None, 1)
            if len(d) != 10 or not ("09:15:00" <= tm[:8] <= "15:29:59"):
                continue
            ts_key = ts_norm[:19]
            try:
                op = float(b["open"])
                cl = float(b["close"])
            except (KeyError, TypeError, ValueError):
                continue
            if not (math.isfinite(op) and math.isfinite(cl) and op > 0.0 and cl > 0.0):
                continue
            sym_map = bounds.setdefault(d, {})
            rec = sym_map.get(sym)
            if rec is None:
                sym_map[sym] = [ts_key, op, ts_key, cl]
            else:
                if ts_key < rec[0]:
                    rec[0], rec[1] = ts_key, op
                if ts_key >= rec[2]:
                    rec[2], rec[3] = ts_key, cl
    daily = {d: {sym: (rec[1], rec[3]) for sym, rec in sym_map.items()} for d, sym_map in bounds.items()}
    return sorted(daily.keys()), daily


def _map_from_daily(
    sorted_dates: list[str],
    daily: dict[str, dict[str, tuple[float, float]]],
    target_date: str,
    *,
    max_oc_pct: float = 4.0,
    max_2sess_cc_pct: float = 6.0,
) -> tuple[dict[str, tuple[float | None, float | None, str | None]], dict]:
    target_d = str(target_date)[:10]
    min_syms = 100 if any(len(v) >= 100 for v in daily.values()) else 1
    prior_all = [d for d in sorted_dates if d < target_d]
    ignored_mock = [d for d in prior_all if len(daily.get(d, {})) < min_syms]
    prior_dates = [d for d in prior_all if len(daily.get(d, {})) >= min_syms]

    p1 = prior_dates[-1] if len(prior_dates) >= 1 else None
    p2 = prior_dates[-2] if len(prior_dates) >= 2 else None
    p3 = prior_dates[-3] if len(prior_dates) >= 3 else None
    d1 = daily.get(p1, {}) if p1 else {}
    d2 = daily.get(p2, {}) if p2 else {}
    d3 = daily.get(p3, {}) if p3 else {}

    recent_syms = set(d1.keys()) | set(d2.keys()) | set(d3.keys())
    missing_p1 = len(recent_syms - set(d1.keys()))

    exh_map: dict[str, tuple[float | None, float | None, str | None]] = {}
    blocked = 0
    for sym, (o1, c1) in d1.items():
        oc = ((c1 - o1) / o1 * 100.0) if (o1 > 0.0 and math.isfinite(o1) and math.isfinite(c1)) else None
        if oc is not None and not math.isfinite(oc):
            oc = None
        r3 = None
        if p3 and sym in d3:
            c3 = d3[sym][1]
            if c3 > 0.0 and math.isfinite(c3) and math.isfinite(c1):
                val = (c1 - c3) / c3 * 100.0
                if math.isfinite(val):
                    r3 = val
        reasons = []
        if oc is not None and oc >= max_oc_pct:
            reasons.append(f"prevOC {oc:+.2f}% >= {max_oc_pct:.1f}%")
        if r3 is not None and r3 >= max_2sess_cc_pct:
            reasons.append(f"2sCC {r3:+.2f}% >= {max_2sess_cc_pct:.1f}%")
        reason = " | ".join(reasons) if reasons else None
        if reason:
            blocked += 1
        exh_map[sym] = (oc, r3, reason)

    return exh_map, {
        "prior_dates": prior_dates[-3:],
        "blocked": blocked,
        "missing_p1": missing_p1,
        "ignored_mock_dates": ignored_mock,
    }


def build_prior_exhaustion_map(
    bar_store: dict,
    target_date: str,
    *,
    max_oc_pct: float = 4.0,
    max_2sess_cc_pct: float = 6.0,
) -> tuple[dict[str, tuple[float | None, float | None, str | None]], dict]:
    """One-shot builder for live/paper startup (holds no reference to bar_store)."""
    sorted_dates, daily = build_daily_ohlc(bar_store)
    return _map_from_daily(
        sorted_dates, daily, target_date,
        max_oc_pct=max_oc_pct, max_2sess_cc_pct=max_2sess_cc_pct,
    )


def _bar_sig(bs) -> tuple[int, str, str]:
    if not bs:
        return (0, "", "")
    return (
        len(bs),
        str(bs[0].get("timestamp", "")) if bs[0] else "",
        str(bs[-1].get("timestamp", "")) if bs[-1] else "",
    )


def get_cached_exhaustion_map(
    bar_store: dict,
    target_date: str,
    *,
    max_oc_pct: float = 4.0,
    max_2sess_cc_pct: float = 6.0,
) -> dict[str, tuple[float | None, float | None, str | None]]:
    """Cached lookup for multi-day backtests (holds no strong reference to bar_store)."""
    total_bars = 0
    first_sym = None
    last_sym = None
    first_bars = ()
    last_bars = ()
    if bar_store:
        for k, v in bar_store.items():
            if first_sym is None:
                first_sym = k
                first_bars = v or ()
            last_sym = k
            last_bars = v or ()
            if v:
                total_bars += len(v)

    src_key = (
        id(bar_store),
        len(bar_store),
        total_bars,
        first_sym,
        _bar_sig(first_bars),
        last_sym,
        _bar_sig(last_bars),
    )
    if _STORE_CACHE["key"] != src_key:
        dates, daily = build_daily_ohlc(bar_store)
        _STORE_CACHE.update({"key": src_key, "dates": dates, "daily": daily})
        _DAY_CACHE.update({"key": None, "map": {}})

    target_d = str(target_date)[:10]
    day_key = (src_key, target_d, max_oc_pct, max_2sess_cc_pct)
    if _DAY_CACHE["key"] != day_key:
        exh_map, _ = _map_from_daily(
            _STORE_CACHE["dates"], _STORE_CACHE["daily"], target_d,
            max_oc_pct=max_oc_pct, max_2sess_cc_pct=max_2sess_cc_pct,
        )
        _DAY_CACHE.update({"key": day_key, "map": exh_map})
    return _DAY_CACHE["map"]
