"""الدرس الثاني — جلب لقطة واحدة من Finnhub وتحويلها إلى رسالة."""

import argparse
import getpass
import json
import os
import sys
from http.client import HTTPException
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from quote import normalize_quote


def read_api_key() -> str:
    key = os.getenv("FINNHUB_API_KEY", "").strip()
    if not key and sys.stdin.isatty():
        key = getpass.getpass("Finnhub API key (hidden): ").strip()
    if not key:
        raise ValueError("Missing API key. Run in PowerShell or set FINNHUB_API_KEY.")
    if not key.isascii() or not key.isprintable() or " " in key:
        raise ValueError("Check your API key for extra characters.")
    return key


def fetch_quote(symbol: str, api_key: str) -> dict:
    """نرسل طلب GET واحدًا ونترك التحقق من السعر والوقت لدالة الدرس الأول."""
    query = urlencode({"symbol": symbol})
    request = Request(f"https://finnhub.io/api/v1/quote?{query}")
    # نرسل المفتاح في الترويسة للعنوان الأصلي فقط.
    request.add_unredirected_header("X-Finnhub-Token", api_key)
    try:
        with urlopen(request, timeout=10) as response:
            raw = json.load(response)
    except HTTPError as error:
        hints = {
            401: "Check your Finnhub API key.",
            403: "Check your access to this symbol and endpoint.",
            429: "Rate limit reached. Wait before retrying.",
        }
        hint = hints.get(error.code, "Finnhub request failed.")
        raise RuntimeError(f"HTTP {error.code} - {hint}") from None
    except (OSError, HTTPException):
        raise RuntimeError("Network error or timeout. Check your connection.") from None
    except (json.JSONDecodeError, UnicodeDecodeError):
        raise ValueError("Invalid JSON response from Finnhub.") from None

    if not isinstance(raw, dict) or "error" in raw:
        raise ValueError("Finnhub did not return a quote. Check symbol and access.")
    return raw


def main() -> int:
    parser = argparse.ArgumentParser(description="Fetch one Finnhub quote.")
    parser.add_argument("symbol", nargs="?", default="AAPL")
    parser.add_argument("--explain", action="store_true", help="Show source c and t.")
    args = parser.parse_args()
    symbol = args.symbol.strip().upper()
    if not symbol:
        parser.error("Missing symbol")

    try:
        raw = fetch_quote(symbol, read_api_key())
        event = normalize_quote(symbol, raw)
    except (ValueError, RuntimeError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    except (KeyboardInterrupt, EOFError):
        print("Cancelled.", file=sys.stderr)
        return 1

    if args.explain:
        print(f"Finnhub: c={raw['c']}  t={raw['t']}", file=sys.stderr)
    print(json.dumps(event))
    return 0


if __name__ == "__main__":
    sys.exit(main())
