import os

import pytest

from kafka.admin import KafkaAdminClient


@pytest.mark.integration
def test_kafka_connection_when_broker_is_configured():
    broker = os.getenv("TEST_KAFKA_BOOTSTRAP")
    if not os.getenv("RUN_INTEGRATION_TESTS") or not broker:
        pytest.skip("RUN_INTEGRATION_TESTS=1 et TEST_KAFKA_BOOTSTRAP requis")
    admin = KafkaAdminClient(bootstrap_servers=broker, request_timeout_ms=5000)
    try:
        assert "crypto-prices" in admin.list_topics()
    finally:
        admin.close()
