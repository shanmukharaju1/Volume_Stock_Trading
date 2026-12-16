import os
from pathlib import Path
from io import StringIO
import pandas as pd
import requests

CACHE_DIR = Path(__file__).resolve().parent
UNIVERSE_CACHE = CACHE_DIR / "nifty_total_market_750.csv"

# Official NSE Archive constituent URLs
NSE_INDEX_URLS = {
    "NIFTY_TOTAL_MARKET": "https://archives.nseindia.com/content/indices/ind_niftytotalmarket_list.csv",
    "NIFTY_500": "https://archives.nseindia.com/content/indices/ind_nifty500list.csv",
    "NIFTY_MICROCAP_250": "https://archives.nseindia.com/content/indices/ind_niftymicrocap250list.csv",
}

# Delisted or renamed symbols to discard
EXCLUDED_SYMBOLS = {"ICICIPRULI", "TATAMOTORS_DVR"}

# Direct high-momentum watchlist additions
CUSTOM_ADDITIONS = [
    "SHAKTIPUMP", "OLAELEC", "PPLPHARMA", "ZEEL",
    "SUZLON", "IREDA", "ZOMATO", "JIOFIN", "CDSL"
]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}


def download_csv(url: str, session: requests.Session) -> pd.DataFrame:
    """Download constituent CSV directly from NSE archives."""
    try:
        resp = session.get(url, headers=HEADERS, timeout=12)
        if resp.status_code == 200:
            return pd.read_csv(StringIO(resp.text))
    except Exception:
        pass
    return pd.DataFrame()


def get_market_universe(refresh: bool = False) -> list[str]:
    """
    Returns unique sorted symbols covering the entire Nifty Total Market (750 stocks)
    plus custom high-momentum additions.
    """
    symbols = set(CUSTOM_ADDITIONS)

    # 1. Load from cache if refresh is not requested
    if not refresh and UNIVERSE_CACHE.exists():
        try:
            df = pd.read_csv(UNIVERSE_CACHE)
            if "Symbol" in df.columns:
                symbols.update(df["Symbol"].dropna().str.strip().unique().tolist())
                cleaned = sorted(symbols - EXCLUDED_SYMBOLS)
                print(f"[+] Loaded {len(cleaned)} symbols from local cache ({UNIVERSE_CACHE.name}).")
                return cleaned
        except Exception:
            pass

    # 2. Fetch fresh index constituents from NSE
    print("[*] Downloading Nifty Total Market (750 stocks) constituents from NSE...")
    session = requests.Session()
    try:
        session.get("https://www.nseindia.com", headers=HEADERS, timeout=10)
    except Exception:
        pass

    # Pull Nifty Total Market (and fallback/merge Nifty 500 + Microcap 250)
    downloaded_any = False
    for key in ["NIFTY_TOTAL_MARKET", "NIFTY_500", "NIFTY_MICROCAP_250"]:
        url = NSE_INDEX_URLS[key]
        df_idx = download_csv(url, session)
        if not df_idx.empty and "Symbol" in df_idx.columns:
            downloaded_any = True
            for sym in df_idx["Symbol"].dropna().str.strip().tolist():
                if not sym.startswith("DUMMY") and "-" not in sym:
                    symbols.add(sym)
            print(f"    -> Successfully pulled {key}")

    cleaned = sorted(symbols - EXCLUDED_SYMBOLS)

    # 3. Save combined universe to CSV
    if downloaded_any and len(cleaned) >= 500:
        pd.DataFrame({"Symbol": cleaned}).to_csv(UNIVERSE_CACHE, index=False)
        print(f"[+] Successfully saved {len(cleaned)} symbols to {UNIVERSE_CACHE.name}.")
        return cleaned

    if UNIVERSE_CACHE.exists():
        df = pd.read_csv(UNIVERSE_CACHE)
        return sorted(set(df["Symbol"].dropna().tolist()) - EXCLUDED_SYMBOLS)

    return sorted(cleaned)


if __name__ == "__main__":
    universe = get_market_universe(refresh=True)
    print(f"\n[*] Total Unique Symbols in Universe: {len(universe)}")