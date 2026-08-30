
BEGIN;

CREATE TABLE IF NOT EXISTS crypto_prices (
  id SERIAL PRIMARY KEY,
  crypto_id VARCHAR(50),
  symbol VARCHAR(10),
  price_usd NUMERIC(18, 8),
  market_cap BIGINT,
  volume_24h BIGINT,
  price_change_24h NUMERIC(10, 2),
  timestamp TIMESTAMPTZ NOT NULL,
  ingestion_timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  source VARCHAR(50),
  name VARCHAR(100)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_crypto_prices_crypto_ts
  ON crypto_prices (crypto_id, "timestamp");
CREATE INDEX IF NOT EXISTS idx_crypto_prices_symbol_ts
  ON crypto_prices (symbol, timestamp);
CREATE INDEX IF NOT EXISTS idx_crypto_prices_ts
  ON crypto_prices (timestamp);

ALTER TABLE crypto_prices ADD COLUMN IF NOT EXISTS ingestion_timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW();

CREATE TABLE IF NOT EXISTS daily_crypto_stats (
  date DATE,
  crypto_id VARCHAR(50),
  avg_price NUMERIC(18, 8),
  min_price NUMERIC(18, 8),
  max_price NUMERIC(18, 8),
  avg_volume NUMERIC(24, 2),
  avg_change_24h NUMERIC(10, 4),
  median_price NUMERIC(18, 8),
  volatility NUMERIC(18, 8),
  observation_count INTEGER NOT NULL DEFAULT 0 CHECK (observation_count >= 0),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (date, crypto_id)
);

CREATE INDEX IF NOT EXISTS idx_daily_stats_crypto
  ON daily_crypto_stats (crypto_id);
CREATE INDEX IF NOT EXISTS idx_daily_stats_date
  ON daily_crypto_stats (date);

ALTER TABLE daily_crypto_stats ADD COLUMN IF NOT EXISTS avg_volume NUMERIC(24, 2);
ALTER TABLE daily_crypto_stats ADD COLUMN IF NOT EXISTS avg_change_24h NUMERIC(10, 4);
ALTER TABLE daily_crypto_stats ADD COLUMN IF NOT EXISTS median_price NUMERIC(18, 8);
ALTER TABLE daily_crypto_stats ADD COLUMN IF NOT EXISTS observation_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE daily_crypto_stats ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

CREATE TABLE IF NOT EXISTS pipeline_monitoring (
  id SERIAL PRIMARY KEY,
  dag_id VARCHAR(100),
  task_id VARCHAR(100),
  execution_date TIMESTAMP,
  status VARCHAR(20),
  duration INTEGER,
  error_message TEXT,
  created_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pipeline_monitoring_dag_task_exec
  ON pipeline_monitoring (dag_id, task_id, execution_date);
CREATE INDEX IF NOT EXISTS idx_pipeline_monitoring_status
  ON pipeline_monitoring (status);

CREATE TABLE IF NOT EXISTS price_alerts (
  id SERIAL PRIMARY KEY,
  crypto_id VARCHAR(50),
  alert_type VARCHAR(20),
  threshold_value NUMERIC(18, 8),
  current_value NUMERIC(18, 8),
  triggered_at TIMESTAMP,
  message TEXT
);

CREATE INDEX IF NOT EXISTS idx_price_alerts_crypto_time
  ON price_alerts (crypto_id, triggered_at);
CREATE UNIQUE INDEX IF NOT EXISTS uq_price_alerts_event
  ON price_alerts (crypto_id, alert_type, triggered_at);

COMMIT;
