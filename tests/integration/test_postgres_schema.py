import os

import psycopg2
import pytest


@pytest.mark.integration
def test_required_tables_exist():
    if not os.getenv("RUN_INTEGRATION_TESTS"):
        pytest.skip("Définir RUN_INTEGRATION_TESTS=1 avec la stack Docker démarrée")
    conn = psycopg2.connect(os.environ["TEST_DATABASE_URL"])
    with conn, conn.cursor() as cursor:
        cursor.execute("SELECT to_regclass('public.crypto_prices'), to_regclass('public.daily_crypto_stats')")
        assert cursor.fetchone() == ("crypto_prices", "daily_crypto_stats")
