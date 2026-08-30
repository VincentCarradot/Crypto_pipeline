from decimal import Decimal

from consumers.price_processor import parse_ts, safe_int, sanitize_numeric, validate_message

VALID = {"crypto_id": "bitcoin", "price_usd": 65000, "volume_24h": 10, "timestamp": "2026-08-30T10:00:00Z"}


def test_message_validation_accepts_valid_payload():
    assert validate_message(VALID) == (True, None)


def test_message_validation_rejects_bad_price_and_timestamp():
    assert validate_message({**VALID, "price_usd": -1})[0] is False
    assert validate_message({**VALID, "timestamp": "hier"})[0] is False


def test_database_mapping_bounds_and_quantizes_values():
    assert sanitize_numeric("12.345", 10, 2) == Decimal("12.34")
    assert safe_int("1e30") == 9223372036854775807


def test_timestamp_conversion():
    assert parse_ts("2026-08-30T12:00:00+02:00").hour == 10
