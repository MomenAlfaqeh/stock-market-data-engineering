"""المرحلة الأولى | تحويل لقطة سعر واحدة إلى رسالة JSON."""

import json
from datetime import datetime, timezone
from math import isfinite
from pathlib import Path


def normalize_quote(symbol: str, raw: dict) -> dict:
    """نختار الحقول التي ستحتاج إليها أول رسالة في المشروع."""
    symbol = symbol.strip().upper()
    if not symbol:
        raise ValueError("Missing symbol")

    # قد يعيد المصدر رسالة خطأ لا تحتوي على حقول السعر والوقت.
    price = raw.get("c")
    timestamp = raw.get("t")
    if type(price) not in (int, float) or not isfinite(price) or price <= 0:
        raise ValueError("Expected a positive price in c")

    if type(timestamp) is not int or timestamp <= 0:
        raise ValueError("Expected Unix seconds in t")
    try:
        quote_time = datetime.fromtimestamp(timestamp, tz=timezone.utc)
    except (ValueError, OverflowError, OSError) as error:
        raise ValueError("Invalid timestamp in t. Use seconds, not milliseconds") from error

    return {
        "symbol": symbol,
        "price": price,
        "quote_time_utc": quote_time.isoformat(),
    }


def main() -> None:
    sample = Path(__file__).with_name("sample.json")
    raw = json.loads(sample.read_text(encoding="utf-8"))
    event = normalize_quote("AAPL", raw)
    print(json.dumps(event, ensure_ascii=False))


if __name__ == "__main__":
    main()
