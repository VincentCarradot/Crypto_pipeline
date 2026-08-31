import os

import psycopg2
import pytest


@pytest.fixture
def cursor():
    if not os.getenv("RUN_INTEGRATION_TESTS"):
        pytest.skip("RUN_INTEGRATION_TESTS=1 requis")
    connection = psycopg2.connect(os.environ["TEST_DATABASE_URL"])
    try:
        with connection.cursor() as db_cursor:
            yield db_cursor
    finally:
        connection.close()


@pytest.mark.integration
@pytest.mark.parametrize("predicate", ["crypto_id IS NULL", "price_usd IS NULL OR price_usd <= 0", '"timestamp" IS NULL', "volume_24h < 0"])
def test_no_invalid_crypto_prices(cursor, predicate):
    cursor.execute(f"SELECT COUNT(*) FROM crypto_prices WHERE {predicate}")
    assert cursor.fetchone()[0] == 0


@pytest.mark.integration
def test_no_duplicate_crypto_timestamp(cursor):
    cursor.execute('SELECT COUNT(*) FROM (SELECT crypto_id, "timestamp" FROM crypto_prices GROUP BY crypto_id, "timestamp" HAVING COUNT(*) > 1) duplicates')
    assert cursor.fetchone()[0] == 0
