
BEGIN;

CREATE TABLE IF NOT EXISTS crypto_prices (
  id SERIAL PRIMARY KEY,
  crypto_id VARCHAR(50),
  symbol VARCHAR(10),
  price_usd NUMERIC(18, 8),
  market_cap BIGINT,
  volume_24h BIGINT,
  price_change_24h NUMERIC(10, 2),
  timestamp TIMESTAMP,
  source VARCHAR(50),
  name VARCHAR(100)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_crypto_prices_crypto_ts
  ON crypto_prices (crypto_id, "timestamp");
CREATE INDEX IF NOT EXISTS idx_crypto_prices_symbol_ts
  ON crypto_prices (symbol, timestamp);
CREATE INDEX IF NOT EXISTS idx_crypto_prices_ts
  ON crypto_prices (timestamp);

CREATE TABLE IF NOT EXISTS daily_crypto_stats (
  date DATE,
  crypto_id VARCHAR(50),
  avg_price NUMERIC(18, 8),
  min_price NUMERIC(18, 8),
  max_price NUMERIC(18, 8),
  total_volume BIGINT,
  volatility NUMERIC(10, 2),
  PRIMARY KEY (date, crypto_id)
);

CREATE INDEX IF NOT EXISTS idx_daily_stats_crypto
  ON daily_crypto_stats (crypto_id);
CREATE INDEX IF NOT EXISTS idx_daily_stats_date
  ON daily_crypto_stats (date);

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

COMMIT;