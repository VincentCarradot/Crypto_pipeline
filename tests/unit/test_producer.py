
from producers.crypto_collector import build_messages, normalize_ids, parse_coingecko_ts


def test_api_parser_builds_expected_message():
    rows = [{"id": "bitcoin", "symbol": "btc", "name": "Bitcoin", "current_price": 65000, "market_cap": 1, "total_volume": 2, "price_change_percentage_24h": 3.5, "last_updated": "2026-08-30T10:00:00Z"}]
    message = build_messages(rows, ["bitcoin"])[0]
    assert message["crypto_id"] == "bitcoin"
    assert message["price_usd"] == 65000
    assert message["source"] == "coingecko"


def test_timestamp_conversion_is_utc():
    parsed = parse_coingecko_ts("2026-08-30T12:00:00+02:00")
    assert parsed == "2026-08-30T10:00:00Z"


def test_normalize_ids():
    assert normalize_ids(" Bitcoin,ETHEREUM ,, ") == ["bitcoin", "ethereum"]
