from unittest.mock import Mock

from consumers.price_processor import CryptoProcessor


def test_detect_alerts_publishes_each_active_alert():
    processor = CryptoProcessor()
    processor.producer = Mock()
    payload = {"crypto_id": "bitcoin", "price_usd": 200_000, "price_change_24h": -20, "volume_24h": 60_000_000_000, "timestamp": "2026-08-31T08:00:00Z", "high_volatility": True, "volatility": 20}
    alerts = processor.detect_alerts(payload)
    assert {alert["alert_type"] for alert in alerts} == {"price_threshold", "extreme_drop", "high_volume", "high_volatility"}
    assert processor.producer.send.call_count == 4
