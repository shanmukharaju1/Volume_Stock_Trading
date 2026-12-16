import os
import json
import time
import base64
import socket
from datetime import datetime
from pathlib import Path
from typing import Optional
from zoneinfo import ZoneInfo

import urllib3.util.connection as _urllib3_cn
from dotenv import load_dotenv

# Force IPv4 globally for requests/urllib3 and asyncio/websockets
_urllib3_cn.allowed_gai_family = lambda: socket.AF_INET
_orig_getaddrinfo = socket.getaddrinfo


def _ipv4_only_getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):
    return _orig_getaddrinfo(host, port, socket.AF_INET, type, proto, flags)


socket.getaddrinfo = _ipv4_only_getaddrinfo

# Base Paths
BASE_DIR = Path(__file__).resolve().parent
ENV_PATH = BASE_DIR / ".env"
TOKEN_CACHE_FILE = BASE_DIR / "token.json"

# All market-time logic uses IST explicitly (never the machine's local clock).
IST = ZoneInfo("Asia/Kolkata")

# Load Environment Variables
load_dotenv(dotenv_path=ENV_PATH)

API_KEY = os.getenv("HDFC_API_KEY", "").strip()
API_SECRET = os.getenv("HDFC_API_SECRET", "").strip()
REDIRECT_URL = os.getenv("REDIRECT_URL", "https://www.google.com").strip()
BASE_URL = "https://developer.hdfcsec.com/oapi/v1"

# Common NSE Instrument Tokens (from HDFC Security Master)
INSTRUMENT_TOKENS = {
    "RELIANCE": "2885",
    "TCS": "11536",
    "INFY": "1594",
    "HDFCBANK": "1333",
    "ICICIBANK": "4963",
    "SBIN": "3045",
    "GALLANTT": "15438"
}


def now_ist() -> datetime:
    return datetime.now(IST)


def token_expiry(token: str) -> Optional[float]:
    """Returns the JWT 'exp' claim (unix seconds) or None if it can't be decoded."""
    try:
        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        exp = json.loads(base64.urlsafe_b64decode(payload)).get("exp")
        return float(exp) if exp is not None else None
    except Exception:
        return None


def token_is_expired(token: str, leeway_sec: int = 60) -> bool:
    exp = token_expiry(token)
    return exp is not None and time.time() >= exp - leeway_sec


def get_access_token(allow_expired: bool = False) -> str:
    """Reads the session access token from token.json.
    Returns "" if missing, unreadable, or (unless allow_expired) expired."""
    token_path = BASE_DIR / "token.json"
    if not token_path.exists():
        return ""
    try:
        with open(token_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        token = (
            data.get("accessToken")
            or data.get("access_token")
            or data.get("token")
            or (data.get("data") or {}).get("accessToken")
            or ""
        ).strip()
    except Exception as e:
        print(f"[-] Error reading token.json: {e}")
        return ""

    if token and not allow_expired and token_is_expired(token):
        print("[-] Session token has expired. Run auth.py to log in again.")
        return ""
    return token


def get_auth_headers() -> dict:
    """Standardized authenticated HTTP headers."""
    token = get_access_token()
    if not token:
        raise PermissionError("Session token missing or expired. Run auth.py first.")

    return {
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Authorization": token
    }