"""
catalyst_engine.py — P8 Confluence Engine (NSE Corporate Filings + Sector Breadth + 5m [STAIR]).

Shared by both stream_tracker.py (live) and backtest_ranked.py (historical) to guarantee
100% live-vs-backtest parity.
"""

from __future__ import annotations

import inspect
import json
import re
import threading
import time
from collections import defaultdict, deque
from datetime import date, datetime, time as dtime, timedelta
from pathlib import Path
from statistics import median
from typing import Optional

SECTOR_CACHE_FILE = Path("nse_sector_map_cache.json")
FILING_CACHE_FILE = Path("nse_filings_cache_2026_11_12.json")
LIVE_FILING_CACHE_FILE = Path("nse_filings_live_cache.json")

STAIR_START = dtime(10, 15)
STAIR_END = dtime(14, 30)  # Audited P8/P8e window (set to dtime(12, 30) for P8f)
STAIR_MIN_BREADTH_PCT = 0.25
SECTOR_HOT_MIN_BREADTH = 0.70
SECTOR_HOT_MIN_PEERS = 2
SECTOR_PEER_MIN_GAIN = 2.5

SECTOR_INDICES = [
    "NIFTY BANK", "NIFTY AUTO", "NIFTY FINANCIAL SERVICES", "NIFTY FMCG",
    "NIFTY IT", "NIFTY MEDIA", "NIFTY METAL", "NIFTY PHARMA", "NIFTY PSU BANK",
    "NIFTY PRIVATE BANK", "NIFTY REALTY", "NIFTY HEALTHCARE INDEX",
    "NIFTY CONSUMER DURABLES", "NIFTY OIL & GAS", "NIFTY ENERGY",
    "NIFTY INFRASTRUCTURE", "NIFTY COMMODITIES", "NIFTY PSE", "NIFTY CPSE",
    "NIFTY INDIA DEFENCE", "NIFTY CAPITAL MARKETS", "NIFTY INDIA MANUFACTURING",
    "NIFTY INDIA DIGITAL", "NIFTY INDIA TOURISM", "NIFTY CHEMICALS",
    "NIFTY SERVICES SECTOR", "NIFTY MNC",
]

CAT_POS_RE = re.compile(
    r"\b(acqui(?:sition|re|red|ring)|order|contract|bagged|awarded|letter of (?:award|intent)|"
    r"\bloa\b|\bloi\b|usfda|fda approval|approv(?:al|ed)|joint venture|\bjv\b|mou|memorandum of understanding|"
    r"strategic (?:alliance|partnership|tie-up)|stake|buyback|bonus|expansion|commission(?:ed|ing)|"
    r"commercial production|new plant|capacity addition|block deal|preferential|patent|breakthrough|record)\b",
    re.I,
)

CAT_NEG_RE = re.compile(
    r"\b(resign(?:ation|ed)|penalty|fine|search|seizure|raids?|income tax|gst notice|show cause|"
    r"default|insolvency|nclt|closure|shutdown|fire|accident|strike|downgrade|loss of|termination|"
    r"clarification|rumour|spurt in volume|price movement|trading window|esop|allotment of equity|"
    r"newspaper|postal ballot|intimation of (?:schedule|analyst|investor|board meeting)|transcript|audio)\b",
    re.I,
)


def _to_naive_dt(at_dt: datetime | str) -> datetime:
    if isinstance(at_dt, str):
        return datetime.strptime(at_dt, "%Y-%m-%d %H:%M:%S")
    return at_dt.replace(tzinfo=None) if at_dt.tzinfo is not None else at_dt


def parse_filing_dt(row: dict) -> Optional[datetime]:
    for key, fmt in (("sort_date", "%Y-%m-%d %H:%M:%S"), ("an_dt", "%d-%b-%Y %H:%M:%S")):
        val = str(row.get(key, "")).strip()
        if val:
            try:
                return datetime.strptime(val, fmt)
            except ValueError:
                pass
    return None


def _build_nse_client():
    from nse import NSE

    sig = inspect.signature(NSE.__init__)
    kw = {}
    if "download_folder" in sig.parameters:
        kw["download_folder"] = Path(".")
    if "server" in sig.parameters:
        kw["server"] = False
    return NSE(**kw)


def is_qualified_filing(desc: str, text: str) -> bool:
    blob = f"{desc} {text}"
    return bool(CAT_POS_RE.search(blob) and not CAT_NEG_RE.search(blob))


class CatalystEngine:
    """Manages NSE sector-cluster breadth and high-impact corporate filing catalysts."""

    def __init__(self, universe_syms: Optional[set[str]] = None):
        self.universe_syms: set[str] = {s.upper() for s in (universe_syms or set())}
        self.sectors: dict[str, list[str]] = {}
        self.sym_to_sectors: dict[str, list[str]] = {}
        self._catalysts_by_sym: dict[str, list[tuple[datetime, str]]] = defaultdict(list)
        self._seen_keys: set[tuple[str, str, str]] = set()
        self._live_rows: list[dict] = []
        self._lock = threading.Lock()
        self._stop_evt = threading.Event()
        self._poll_thread: Optional[threading.Thread] = None

    def load_sector_map(self, refresh_if_stale_days: Optional[int] = None) -> None:
        needs_fetch = not SECTOR_CACHE_FILE.exists()
        if not needs_fetch and refresh_if_stale_days is not None:
            age_days = (time.time() - SECTOR_CACHE_FILE.stat().st_mtime) / 86400.0
            if age_days >= refresh_if_stale_days:
                needs_fetch = True

        if not needs_fetch:
            try:
                cached = json.loads(SECTOR_CACHE_FILE.read_text(encoding="utf-8"))
                self.sectors = cached.get("sectors", {})
                self.sym_to_sectors = cached.get("sym_to_sectors", {})
                if self.sectors:
                    return
            except Exception:
                needs_fetch = True

        if needs_fetch:
            self._fetch_sector_map_from_nse()

    def _fetch_sector_map_from_nse(self) -> None:
        sectors: dict[str, list[str]] = {}
        sym_to_sectors: dict[str, list[str]] = defaultdict(list)
        try:
            with _build_nse_client() as client:
                for idx_name in SECTOR_INDICES:
                    try:
                        res = client.list_equity_stocks_by_index(idx_name)
                        rows = res.get("data", []) if isinstance(res, dict) else (res or [])
                        members = []
                        for r in rows:
                            s_nm = str(r.get("symbol", "")).strip().upper()
                            if not self.universe_syms or s_nm in self.universe_syms:
                                members.append(s_nm)
                        members = sorted(set(members))
                        if len(members) >= 4:
                            sectors[idx_name] = members
                            for m in members:
                                sym_to_sectors[m].append(idx_name)
                    except Exception:
                        continue
                    time.sleep(0.30)
            if sectors:
                self.sectors = sectors
                self.sym_to_sectors = dict(sym_to_sectors)
                SECTOR_CACHE_FILE.write_text(
                    json.dumps({"sectors": self.sectors, "sym_to_sectors": self.sym_to_sectors}, indent=2),
                    encoding="utf-8",
                )
        except Exception as exc:
            print(f"[CATALYST WARN] NSE sector refresh skipped: {exc}")

    def get_hot_sector(
        self,
        symbol: str,
        gain_map: dict[str, float],
        min_sec_brd: float = SECTOR_HOT_MIN_BREADTH,
        min_peers: int = SECTOR_HOT_MIN_PEERS,
        peer_min_gain: float = SECTOR_PEER_MIN_GAIN,
    ) -> Optional[str]:
        sym = symbol.upper()
        for sec_nm in self.sym_to_sectors.get(sym, ()):
            members = self.sectors.get(sec_nm, ())
            vals = [gain_map[m] for m in members if m in gain_map]
            if len(vals) >= 4:
                grn_ratio = sum(1 for v in vals if v > 0.0) / len(vals)
                strong_peers = sum(1 for v in vals if v >= peer_min_gain)
                if grn_ratio >= min_sec_brd and strong_peers >= min_peers:
                    return f"{sec_nm} ({grn_ratio:.0%}, {strong_peers}p)"
        return None

    def _persist_live_rows(self) -> None:
        try:
            tmp = LIVE_FILING_CACHE_FILE.with_suffix(".tmp")
            tmp.write_text(json.dumps(self._live_rows, indent=2), encoding="utf-8")
            tmp.replace(LIVE_FILING_CACHE_FILE)
        except Exception:
            pass

    def _ingest_rows(self, rows: list[dict], announce_new: bool = False, persist_live: bool = False) -> int:
        added = 0
        with self._lock:
            for r in rows:
                sym = str(r.get("symbol", "")).strip().upper()
                if not sym or (self.universe_syms and sym not in self.universe_syms):
                    continue
                desc = str(r.get("desc", ""))
                text = str(r.get("text", r.get("attchmntText", "")))
                if not is_qualified_filing(desc, text):
                    continue
                dt = parse_filing_dt(r)
                if not dt:
                    continue
                dt_str = dt.strftime("%Y-%m-%d %H:%M:%S")
                key = (sym, dt_str, desc[:40])
                if key in self._seen_keys:
                    continue
                self._seen_keys.add(key)
                summary = f"{desc} | {text}"[:70].replace("\n", " ").strip()
                self._catalysts_by_sym[sym].append((dt, summary))
                self._catalysts_by_sym[sym].sort(key=lambda x: x[0])
                added += 1
                if persist_live:
                    self._live_rows.append({
                        "symbol": sym, "desc": desc, "text": text,
                        "sort_date": dt_str, "an_dt": str(r.get("an_dt", "")),
                    })
                if announce_new:
                    print(f"\n  --> [LIVE FILING CATALYST] {dt.strftime('%H:%M')} {sym:<12} | {summary}")
            if persist_live and added > 0:
                self._persist_live_rows()
        return added

    def load_backtest_cache(self, filing_file: Path = FILING_CACHE_FILE) -> int:
        self.load_sector_map(refresh_if_stale_days=None)
        total_added = 0
        for fp in (filing_file, LIVE_FILING_CACHE_FILE):
            if fp.exists():
                try:
                    rows = json.loads(fp.read_text(encoding="utf-8"))
                    total_added += self._ingest_rows(rows, announce_new=False, persist_live=False)
                except Exception:
                    continue
        return total_added

    def fetch_live_filings(self, days_back: int = 3, announce_new: bool = False) -> int:
        end_d = date.today()
        start_d = end_d - timedelta(days=days_back)
        rows = []
        try:
            with _build_nse_client() as client:
                sig = inspect.signature(client.announcements)
                kw = {}
                if "index" in sig.parameters:
                    kw["index"] = "equities"
                if "from_date" in sig.parameters:
                    kw["from_date"] = datetime(start_d.year, start_d.month, start_d.day)
                    kw["to_date"] = datetime(end_d.year, end_d.month, end_d.day)
                chunk = client.announcements(**kw)
                if isinstance(chunk, dict):
                    chunk = chunk.get("data", [])
                rows = chunk or []
        except Exception as exc:
            if not announce_new:
                print(f"[CATALYST WARN] Initial NSE filing fetch failed: {exc}")
            return 0
        return self._ingest_rows(rows, announce_new=announce_new, persist_live=True)

    def start_live_polling(self, poll_interval_sec: int = 60) -> None:
        self.load_sector_map(refresh_if_stale_days=7)
        if LIVE_FILING_CACHE_FILE.exists():
            try:
                existing = json.loads(LIVE_FILING_CACHE_FILE.read_text(encoding="utf-8"))
                self._live_rows = list(existing)
                self._ingest_rows(existing, announce_new=False, persist_live=False)
            except Exception:
                pass
        seeded = self.fetch_live_filings(days_back=3, announce_new=False)
        active_now = self.get_active_catalyst_symbols(datetime.now())
        print(
            f"[*] CatalystEngine ready: {len(self.sectors)} NSE sectors ({len(self.sym_to_sectors)} syms) | "
            f"{seeded} new filings loaded ({len(active_now)} active catalyst symbols now)."
        )
        if active_now:
            sample = ", ".join(sorted(active_now)[:12])
            suffix = f" (+{len(active_now) - 12} more)" if len(active_now) > 12 else ""
            print(f"    Active catalyst watchlist: {sample}{suffix}")

        if self._poll_thread and self._poll_thread.is_alive():
            return

        def _loop():
            while not self._stop_evt.wait(poll_interval_sec):
                self.fetch_live_filings(days_back=1, announce_new=True)

        self._poll_thread = threading.Thread(target=_loop, name="nse-filing-poller", daemon=True)
        self._poll_thread.start()

    def stop_live_polling(self) -> None:
        self._stop_evt.set()

    def get_catalyst(self, symbol: str, at_dt: datetime | str) -> Optional[tuple[datetime, str]]:
        dt_cur = _to_naive_dt(at_dt)
        lb_hours = 72 if dt_cur.weekday() == 0 else 24
        lo_dt = dt_cur - timedelta(hours=lb_hours)
        with self._lock:
            evts = self._catalysts_by_sym.get(symbol.upper())
            if not evts:
                return None
            hits = [e for e in evts if lo_dt <= e[0] <= dt_cur]
            return hits[-1] if hits else None

    def get_active_catalyst_symbols(self, at_dt: datetime | str) -> set[str]:
        dt_cur = _to_naive_dt(at_dt)
        with self._lock:
            syms = list(self._catalysts_by_sym.keys())
        return {s for s in syms if self.get_catalyst(s, dt_cur) is not None}


class StairTracker:
    """Tracks per-symbol 5-minute VWAP staircase & 30m Relative Strength identically in live & backtest."""

    def __init__(self):
        self._state: dict[str, dict] = {}
        self._ret30_by_ts: dict[str, dict[str, float]] = defaultdict(dict)

    def reset(self) -> None:
        self._state.clear()
        self._ret30_by_ts.clear()

    def update_1m_bar(
        self,
        symbol: str,
        ts: str,
        op: float,
        hi: float,
        lo: float,
        cl: float,
        vol: float,
        prev_close: float,
    ) -> Optional[dict]:
        if prev_close <= 0 or cl <= 0:
            return None
        tm = ts.split(" ")[1] if " " in ts else ts
        st = self._state.get(symbol)
        if st is None:
            st = {
                "tr_q": deque(maxlen=14),
                "closes": deque(maxlen=35),
                "prev_c": prev_close,
                "cum_pv": 0.0,
                "cum_vol": 0.0,
                "cum_turn": 0.0,
                "bars_5m": [],
                "cur_bkt": None,
                "o5": 0.0, "h5": 0.0, "l5": 0.0, "c5": 0.0, "v5": 0.0,
                "last_ts5": "",
            }
            self._state[symbol] = st

        tr = max(hi - lo, abs(hi - st["prev_c"]), abs(lo - st["prev_c"]))
        st["tr_q"].append(tr)
        st["prev_c"] = cl
        atr_pct = ((sum(st["tr_q"]) / len(st["tr_q"])) / cl * 100.0) if st["tr_q"] else 1.0

        st["cum_pv"] += ((hi + lo + cl) / 3.0) * vol
        st["cum_vol"] += vol
        vwap = (st["cum_pv"] / st["cum_vol"]) if st["cum_vol"] > 0 else cl
        st["cum_turn"] += cl * vol
        dg = ((cl - prev_close) / prev_close) * 100.0

        if len(st["closes"]) >= 30:
            c_old = st["closes"][-30]
            if c_old > 0:
                self._ret30_by_ts[ts][symbol] = ((cl - c_old) / c_old) * 100.0
        st["closes"].append(cl)

        hh, mm = int(tm[:2]), int(tm[3:5])
        bkt = (hh * 60 + mm) // 5
        if st["cur_bkt"] is None:
            st["cur_bkt"] = bkt
            st["o5"], st["h5"], st["l5"], st["c5"], st["v5"], st["last_ts5"] = op, hi, lo, cl, vol, ts
        elif bkt == st["cur_bkt"]:
            if hi > st["h5"]:
                st["h5"] = hi
            if lo < st["l5"]:
                st["l5"] = lo
            st["c5"] = cl
            st["v5"] += vol
            st["last_ts5"] = ts
        else:
            st["bars_5m"].append({
                "o": st["o5"], "h": st["h5"], "l": st["l5"],
                "c": st["c5"], "v": st["v5"], "ts": st["last_ts5"],
            })
            st["cur_bkt"] = bkt
            st["o5"], st["h5"], st["l5"], st["c5"], st["v5"], st["last_ts5"] = op, hi, lo, cl, vol, ts

        t_obj = dtime(hh, mm)
        if mm % 5 != 4 or not (STAIR_START <= t_obj <= STAIR_END):
            return None

        bars_5m = st["bars_5m"]
        if len(bars_5m) < 12 or not (20.0 <= cl <= 99500.0):
            return None

        o5, h5, l5, c5, v5 = st["o5"], st["h5"], st["l5"], st["c5"], st["v5"]
        b1, b2 = bars_5m[-1], bars_5m[-2]
        if not (
            c5 > vwap
            and c5 > o5
            and c5 > b1["c"] > b2["c"]
            and l5 >= b1["l"] >= b2["l"]
            and 2.0 <= dg <= 8.5
            and st["cum_turn"] >= 2.0e7
        ):
            return None

        cnh5 = ((h5 - c5) / (h5 - l5)) if h5 > l5 else 0.0
        prior_hi5 = max(x["h"] for x in bars_5m)
        avg_v5 = sum(x["v"] for x in bars_5m[-12:]) / 12.0
        rvol_5m = (v5 / avg_v5) if avg_v5 > 0 else 0.0
        c_30 = bars_5m[-6]["c"]
        if cnh5 > 0.35 or c5 < prior_hi5 * 0.998 or rvol_5m < 1.5 or c_30 <= 0:
            return None

        ret30_stock = ((c5 - c_30) / c_30) * 100.0
        return {
            "symbol": symbol,
            "ts": ts,
            "price": c5,
            "day_gain_pct": dg,
            "rvol_5m": rvol_5m,
            "ret30_stock": ret30_stock,
            "atr_pct": atr_pct,
        }

    def finalize_rs30(self, cand: dict) -> Optional[dict]:
        vals = list(self._ret30_by_ts.get(cand["ts"], {}).values())
        mkt_med = median(vals) if len(vals) >= 50 else 0.0
        rs30 = cand["ret30_stock"] - mkt_med
        if rs30 < 1.5:
            return None
        out = dict(cand)
        out["rs30"] = rs30
        out["score"] = rs30 * cand["rvol_5m"] * max(cand["day_gain_pct"], 0.5)
        return out

    def prune_old_ret30(self, keep_last: int = 5) -> None:
        if len(self._ret30_by_ts) > keep_last:
            for k in sorted(self._ret30_by_ts.keys())[:-keep_last]:
                self._ret30_by_ts.pop(k, None)
