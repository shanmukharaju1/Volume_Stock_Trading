"""Resolve the watchlist against the InvestRight NSE equity master."""
import json
import math
from collections import defaultdict
from pathlib import Path

from historical_loader import _load_hdfc_master_rows

TOKEN_MAP_FILE = Path(__file__).with_name("token_map.json")


def resolve_universe(symbols, rows, existing):
    """Match exact names. A saved token can disambiguate multiple NSE series."""
    candidates = defaultdict(set)
    owners = defaultdict(set)
    for row in rows:
        if row.get("exchange", "").strip() != "NSE" or row.get("instrument_segment", "").strip() != "EQUITY":
            continue
        name = (row.get("symbol_name") or "").strip().upper()
        token = (row.get("exch_security_id") or "").strip()
        try:
            close = float(row.get("close_price") or 0)
            lot = float(row.get("lot_size") or 0)
        except ValueError:
            continue
        if not name or not token.isdecimal() or int(token) <= 0 or lot != 1 or not (math.isfinite(close) and close > 0):
            continue
        candidates[name].add(token)
        owners[token].add(name)
    result = {}
    for symbol in sorted(set(symbols)):
        choices = {t for t in candidates[symbol] if len(owners[t]) == 1}
        prior = str(existing.get(symbol, ""))
        if prior in choices:
            result[symbol] = prior
        elif len(choices) == 1:
            result[symbol] = next(iter(choices))
    return result


def build_token_map(refresh=False):
    existing = json.loads(TOKEN_MAP_FILE.read_text(encoding="utf-8")) if TOKEN_MAP_FILE.exists() else {}
    if existing and not refresh:
        return existing
    from universe import get_market_universe
    symbols = set(get_market_universe()) | set(existing)
    resolved = resolve_universe(symbols, _load_hdfc_master_rows(force_refresh=refresh), existing)
    missing = sorted(symbols - resolved.keys())
    if missing:
        print("[!] Unresolved NSE symbols:", ", ".join(missing))
    if not resolved or not existing.keys() <= resolved.keys():
        raise SystemExit("Incomplete master. Existing map preserved. Check unresolved symbols before replacing it.")
    tmp = TOKEN_MAP_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(resolved, indent=4), encoding="utf-8")
    tmp.replace(TOKEN_MAP_FILE)
    print(f"[+] Resolved {len(resolved)}/{len(symbols)} watchlist symbols from InvestRight.")
    return resolved


if __name__ == "__main__":
    build_token_map(refresh=True)
