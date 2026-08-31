from consumers.price_processor import validate_message


def valid_message():
    return {"crypto_id": "bitcoin", "price_usd": 50_000, "volume_24h": 1_000, "timestamp": "2026-08-31T08:00:00Z"}


def test_valid_crypto_message():
    assert validate_message(valid_message()) == (True, None)


def test_required_fields_are_rejected_when_missing():
    for field in ("crypto_id", "price_usd", "timestamp"):
        payload = valid_message()
        payload.pop(field)
        valid, reason = validate_message(payload)
        assert valid is False
        assert field in reason


def test_negative_volume_is_rejected():
    valid, reason = validate_message({**valid_message(), "volume_24h": -1})
    assert valid is False
    assert "volume_24h" in reason
