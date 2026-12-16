import os
import json
from pathlib import Path
from urllib.parse import urlparse, parse_qs

import requests
from dotenv import load_dotenv

from config import token_is_expired

# Path resolution
BASE_DIR = Path(__file__).resolve().parent
ENV_PATH = BASE_DIR / ".env"
TOKEN_CACHE_FILE = BASE_DIR / "token.json"

load_dotenv(dotenv_path=ENV_PATH)

API_KEY = os.getenv("HDFC_API_KEY")
API_SECRET = os.getenv("HDFC_API_SECRET")
BASE_URL = "https://developer.hdfcsec.com/oapi/v1"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Content-Type": "application/json"
}


def extract_request_token(redirect_input: str) -> str:
    """Extract requestToken from raw string or full redirect URL (case-insensitive)."""
    redirect_input = redirect_input.strip()
    if redirect_input.startswith("http://") or redirect_input.startswith("https://"):
        parsed = urlparse(redirect_input)
        query_params = parse_qs(parsed.query)
        normalized = {k.lower(): v[0] for k, v in query_params.items()}

        for key in ["requesttoken", "request_token", "code", "token"]:
            if key in normalized:
                return normalized[key]

        raise ValueError(f"Could not find token parameter in URL. Found keys: {list(query_params.keys())}")
    return redirect_input


def exchange_token(request_token: str) -> dict:
    url = f"{BASE_URL}/access-token"
    params = {"api_key": API_KEY, "request_token": request_token}
    payload = {"apiSecret": API_SECRET}

    print(f"\n[*] Requesting access token from: {url}")
    response = requests.post(url, params=params, json=payload, headers=HEADERS, timeout=15)
    print(f"[*] Response Status Code: {response.status_code}")
    # NOTE: the response body contains the access token - never print it.

    try:
        data = response.json()
    except Exception:
        print(f"[-] Non-JSON response from token endpoint (HTTP {response.status_code}).")
        return {}

    token = data.get("accessToken") or data.get("access_token") or (data.get("data") or {}).get("accessToken")

    if response.status_code in (200, 201) and token:
        with open(TOKEN_CACHE_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=4)
        try:
            os.chmod(TOKEN_CACHE_FILE, 0o600)  # owner-only (no-op on some Windows setups)
        except OSError:
            pass
        print("\n[+] Success! Session token saved to token.json")
        return data

    safe = {k: v for k, v in data.items() if "token" not in k.lower()}
    print(f"\n[-] Authentication failed: {safe}")
    return data


def authenticate():
    """Authenticate and return an active access token."""
    if not API_KEY or not API_SECRET:
        print("[-] HDFC_API_KEY / HDFC_API_SECRET missing. Set them in .env.")
        return None

    if TOKEN_CACHE_FILE.exists():
        try:
            with open(TOKEN_CACHE_FILE, "r", encoding="utf-8") as f:
                saved = json.load(f)
            token = saved.get("accessToken") or (saved.get("data") or {}).get("accessToken")
            if token and not token_is_expired(token):
                print("[+] Loaded existing session access token from token.json.")
                return token
            if token:
                print("[!] Cached session token has expired; logging in again.")
        except Exception as exc:
            print(f"[!] Could not read cached token ({exc}); logging in again.")

    login_url = f"{BASE_URL}/login?api_key={API_KEY}"
    print("\n" + "=" * 60)
    print("STEP 1: LOGIN TO GENERATE ACCESS TOKEN")
    print("=" * 60)
    print("1. Open this link in your browser:")
    print(f"\n   {login_url}\n")
    print("2. Log in with your HDFC credentials and complete 2FA.")
    print("3. Copy the full URL from your browser address bar when Google opens.")
    print("=" * 60 + "\n")

    redirect_url = input("Paste the redirected URL here: ")
    request_token = extract_request_token(redirect_url)
    print("[*] Request token extracted.")

    result = exchange_token(request_token)
    return result.get("accessToken") or (result.get("data") or {}).get("accessToken")


if __name__ == "__main__":
    access_token = authenticate()
    if access_token:
        print(f"[+] Active Access Token Ready: {access_token[:6]}...{access_token[-4:]}")
