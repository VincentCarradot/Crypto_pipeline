"""Agrégation quotidienne distribuée des prix stockés dans PostgreSQL."""

import argparse
import os
from datetime import date, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", default=(date.today() - timedelta(days=1)).isoformat())
    return parser.parse_args()


def jdbc_options():
    host = os.getenv("PG_HOST", "postgres")
    port = os.getenv("PG_PORT", "5432")
    database = os.getenv("PG_DB", "cryptowatch_db")
    return {
        "url": f"jdbc:postgresql://{host}:{port}/{database}",
        "user": os.getenv("PG_USER", "airflow"),
        "password": os.environ["PG_PASSWORD"],
        "driver": "org.postgresql.Driver",
    }


def aggregate(prices, stat_date):
    return (
        prices.filter(F.to_date("timestamp") == F.lit(stat_date).cast("date"))
        .filter((F.col("price_usd") > 0) & F.col("crypto_id").isNotNull())
        .groupBy("crypto_id")
        .agg(
            F.avg("price_usd").alias("avg_price"),
            F.min("price_usd").alias("min_price"),
            F.max("price_usd").alias("max_price"),
            F.avg("volume_24h").alias("avg_volume"),
            F.avg("price_change_24h").alias("avg_change_24h"),
            F.expr("percentile_approx(price_usd, 0.5)").alias("median_price"),
            F.coalesce(F.stddev_pop("price_usd"), F.lit(0)).alias("volatility"),
            F.count("*").alias("observation_count"),
        )
        .withColumn("date", F.lit(stat_date).cast("date"))
        .withColumn("created_at", F.current_timestamp())
        .select(
            "date", "crypto_id", "avg_price", "min_price", "max_price",
            "avg_volume", "avg_change_24h", "median_price", "volatility",
            "observation_count", "created_at",
        )
    )


def main():
    args = parse_args()
    opts = jdbc_options()
    spark = SparkSession.builder.appName("daily-crypto-stats").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        query = f"(SELECT * FROM crypto_prices WHERE timestamp >= DATE '{args.date}' AND timestamp < DATE '{args.date}' + INTERVAL '1 day') prices"
        prices = spark.read.format("jdbc").options(**opts, dbtable=query).load()
        stats = aggregate(prices, args.date)
        if stats.limit(1).count() == 0:
            raise RuntimeError(f"Aucune donnée valide pour {args.date}")

        # Une table de staging rend l'écriture Spark atomique vis-à-vis de l'upsert.
        staging = "daily_crypto_stats_staging"
        stats.write.format("jdbc").options(**opts, dbtable=staging).mode("overwrite").save()

        import psycopg2
        conn = psycopg2.connect(
            host=os.getenv("PG_HOST", "postgres"), port=os.getenv("PG_PORT", "5432"),
            dbname=os.getenv("PG_DB", "cryptowatch_db"), user=opts["user"], password=opts["password"],
        )
        with conn, conn.cursor() as cursor:
            cursor.execute("""
                INSERT INTO daily_crypto_stats
                SELECT * FROM daily_crypto_stats_staging
                ON CONFLICT (date, crypto_id) DO UPDATE SET
                  avg_price=EXCLUDED.avg_price, min_price=EXCLUDED.min_price,
                  max_price=EXCLUDED.max_price, avg_volume=EXCLUDED.avg_volume,
                  avg_change_24h=EXCLUDED.avg_change_24h,
                  median_price=EXCLUDED.median_price, volatility=EXCLUDED.volatility,
                  observation_count=EXCLUDED.observation_count, created_at=EXCLUDED.created_at
            """)
            cursor.execute("DROP TABLE daily_crypto_stats_staging")
        conn.close()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
