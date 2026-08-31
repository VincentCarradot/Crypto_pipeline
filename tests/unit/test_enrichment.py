from unittest.mock import Mock

from consumers.price_processor import CryptoProcessor


def processor_without_external_connections():
    processor = CryptoProcessor()
    processor.redis = Mock()
    processor.redis.get.return_value = None
    return processor


def test_enrichment_computes_volatility_from_previous_price():
    processor = processor_without_external_connections()
    assert processor.enrich_data({"crypto_id": "bitcoin", "price_usd": 100})["volatility"] is None
    enriched = processor.enrich_data({"crypto_id": "bitcoin", "price_usd": 110})
    assert enriched["volatility"] == 10.0
    assert enriched["processing_timestamp"]


def test_enrichment_flags_high_volatility():
    processor = processor_without_external_connections()
    processor.previous_prices["bitcoin"] = 100
    enriched = processor.enrich_data({"crypto_id": "bitcoin", "price_usd": 120})
    assert enriched["high_volatility"] is True
