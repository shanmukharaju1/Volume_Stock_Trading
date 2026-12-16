import json
from pathlib import Path
import pandas as pd
from universe import get_market_universe

BASE_DIR = Path(__file__).resolve().parent
TOKEN_MAP_FILE = BASE_DIR / "token_map.json"
INSTRUMENTS_URL = "https://api.kite.trade/instruments"


def build_token_map(refresh: bool = False) -> dict[str, str]:
    """
    Downloads the daily NSE instrument master and maps the 250 Large & Midcap
    stocks to their official exchange tokens used by HDFC Securities.
    """
    if not refresh and TOKEN_MAP_FILE.exists():
        try:
            with open(TOKEN_MAP_FILE, "r", encoding="utf-8") as f:
                token_map = json.load(f)
                if len(token_map) >= 200:
                    print(f"[+] Loaded {len(token_map)} resolved tokens from local token_map.json.")
                    return token_map
        except Exception:
            pass

    print("[*] Fetching NSE Master Instrument Directory from public registry...")
    universe_symbols = set(get_market_universe())
    token_map = {}

    try:
        # Load registry directly via pandas
        df = pd.read_csv(INSTRUMENTS_URL)

        # Filter strictly for NSE Cash Equities
        nse_eq = df[(df["exchange"] == "NSE") & (df["instrument_type"] == "EQ")]

        # Match symbols in our 250 Large + Midcap universe
        matched = nse_eq[nse_eq["tradingsymbol"].isin(universe_symbols)]

        for _, row in matched.iterrows():
            sym = str(row["tradingsymbol"]).strip().upper()
            tok = str(int(row["exchange_token"])).strip()
            token_map[sym] = tok

        print(f"[+] Successfully mapped {len(token_map)} of {len(universe_symbols)} universe symbols.")
        unmatched = sorted(universe_symbols - set(token_map))
        if unmatched:
            print(f"[!] {len(unmatched)} universe symbols had no NSE token (renamed/delisted?): "
                  f"{', '.join(unmatched[:20])}{' ...' if len(unmatched) > 20 else ''}")

    except Exception as e:
        print(f"[-] Automated master download failed: {e}")

    # Fallback to ensure core liquid names are preserved
    core_fallbacks = {
        "RELIANCE": "2885",
        "TCS": "11536",
        "INFY": "1594",
        "HDFCBANK": "1333",
        "ICICIBANK": "4963",
        "SBIN": "3045",
        "BHARTIARTL": "10604",
        "LT": "11483",
        "ITC": "1660",
        "KOTAKBANK": "1922",
        "AXISBANK": "5900",
        "TITAN": "3506",
        "TRENT": "1964",
        "DIXON": "21690",
        "POLYCAB": "9590"
    }
    for sym, tok in core_fallbacks.items():
        if sym not in token_map:
            token_map[sym] = tok

    # Save to disk
    with open(TOKEN_MAP_FILE, "w", encoding="utf-8") as f:
        json.dump(token_map, f, indent=4)

    print(f"[+] Saved complete mapping to {TOKEN_MAP_FILE.name}")
    return token_map


if __name__ == "__main__":
    tmap = build_token_map(refresh=True)
    sample_keys = list(tmap.keys())[:15]
    print(f"\nSample Token Mappings ({len(tmap)} total):")
    for k in sample_keys:
        print(f"  {k:<14} -> {tmap[k]}")