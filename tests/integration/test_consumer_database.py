import os

import psycopg2
import pytest


@pytest.mark.integration
def test_crypto_price_can_be_inserted_and_read_back():
    if not os.getenv("RUN_INTEGRATION_TESTS"):
        pytest.skip("RUN_INTEGRATION_TESTS=1 requis")
    connection = psycopg2.connect(os.environ["TEST_DATABASE_URL"])
    try:
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO crypto_prices (crypto_id, symbol, price_usd, volume_24h, timestamp, source) VALUES ('integration-test', 'TST', 42.5, 0, '2099-01-01T00:00:00Z', 'pytest') ON CONFLICT (crypto_id, timestamp) DO UPDATE SET price_usd = EXCLUDED.price_usd")
            cursor.execute("SELECT price_usd FROM crypto_prices WHERE crypto_id='integration-test' AND timestamp='2099-01-01T00:00:00Z'")
            assert float(cursor.fetchone()[0]) == 42.5
    finally:
        connection.rollback()
        connection.close()
