-- sql/init.sql
-- Inicialización de la base de datos crypto_db
-- Se ejecuta automáticamente al levantar el contenedor de PostgreSQL

CREATE DATABASE crypto_db;

\c crypto_db;

-- ── Tabla principal de datos de mercado diarios ───────
CREATE TABLE IF NOT EXISTS crypto_market_daily (
    id                      SERIAL PRIMARY KEY,
    coin_id                 VARCHAR(50)     NOT NULL,
    symbol                  VARCHAR(10)     NOT NULL,
    name                    VARCHAR(100)    NOT NULL,
    price_usd               NUMERIC(20, 8),
    market_cap_usd          NUMERIC(25, 2),
    market_cap_rank         INTEGER,
    volume_24h_usd          NUMERIC(25, 2),
    high_24h_usd            NUMERIC(20, 8),
    low_24h_usd             NUMERIC(20, 8),
    price_change_pct_24h    NUMERIC(10, 4),
    price_change_pct_7d     NUMERIC(10, 4),
    circulating_supply      NUMERIC(25, 2),
    all_time_high_usd       NUMERIC(20, 8),
    ath_change_pct          NUMERIC(10, 4),
    pct_below_ath           NUMERIC(10, 4),
    volume_to_mcap_ratio    NUMERIC(15, 8),
    extracted_at            TIMESTAMPTZ     NOT NULL,
    processed_at            TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    -- Idempotencia: un registro por coin por día
    CONSTRAINT uq_coin_date UNIQUE (coin_id, (extracted_at::date))
);

-- ── Tabla de historial de precios ─────────────────────
CREATE TABLE IF NOT EXISTS crypto_price_history (
    id              SERIAL PRIMARY KEY,
    coin_id         VARCHAR(50)     NOT NULL,
    date            DATE            NOT NULL,
    price_usd       NUMERIC(20, 8),
    market_cap_usd  NUMERIC(25, 2),
    volume_usd      NUMERIC(25, 2),
    created_at      TIMESTAMPTZ     DEFAULT NOW(),

    CONSTRAINT uq_coin_history_date UNIQUE (coin_id, date)
);

-- ── Índices para queries analíticas ───────────────────
CREATE INDEX IF NOT EXISTS idx_market_coin_id   ON crypto_market_daily (coin_id);
CREATE INDEX IF NOT EXISTS idx_market_date       ON crypto_market_daily (extracted_at::date);
CREATE INDEX IF NOT EXISTS idx_history_coin_date ON crypto_price_history (coin_id, date);

-- ── Vista analítica: resumen de mercado ───────────────
CREATE OR REPLACE VIEW vw_market_summary AS
SELECT
    coin_id,
    symbol,
    name,
    price_usd,
    market_cap_usd,
    market_cap_rank,
    price_change_pct_24h,
    price_change_pct_7d,
    volume_to_mcap_ratio,
    pct_below_ath,
    extracted_at::date AS data_date
FROM crypto_market_daily
WHERE extracted_at::date = CURRENT_DATE
ORDER BY market_cap_rank;

-- ── Vista: top performers 24h ─────────────────────────
CREATE OR REPLACE VIEW vw_top_performers_24h AS
SELECT
    coin_id,
    symbol,
    name,
    price_usd,
    price_change_pct_24h,
    volume_24h_usd,
    extracted_at::date AS data_date
FROM crypto_market_daily
WHERE extracted_at::date = CURRENT_DATE
ORDER BY price_change_pct_24h DESC;
