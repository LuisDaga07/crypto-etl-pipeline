"""
config/settings.py
Centraliza toda la configuración del proyecto desde variables de entorno.
"""
import os
from dotenv import load_dotenv

load_dotenv()

# ── AWS ───────────────────────────────────────────────
AWS_ACCESS_KEY_ID     = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
AWS_DEFAULT_REGION    = os.getenv("AWS_DEFAULT_REGION", "us-east-1")

# ── S3 ────────────────────────────────────────────────
S3_BUCKET_NAME    = os.getenv("S3_BUCKET_NAME", "crypto-etl-datalake")
S3_RAW_PREFIX     = os.getenv("S3_RAW_PREFIX", "raw/")
S3_PROCESSED_PREFIX = os.getenv("S3_PROCESSED_PREFIX", "processed/")

# ── RDS PostgreSQL ────────────────────────────────────
DB_HOST     = os.getenv("DB_HOST", "localhost")
DB_PORT     = os.getenv("DB_PORT", "5432")
DB_NAME     = os.getenv("DB_NAME", "crypto_db")
DB_USER     = os.getenv("DB_USER", "crypto_user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "")

DATABASE_URL = f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

# ── CoinGecko ─────────────────────────────────────────
COINGECKO_BASE_URL = os.getenv("COINGECKO_BASE_URL", "https://api.coingecko.com/api/v3")
COINGECKO_API_KEY  = os.getenv("COINGECKO_API_KEY", "")

# Coins a monitorear
TARGET_COINS = ["bitcoin", "ethereum", "solana", "cardano", "polkadot"]
VS_CURRENCY  = "usd"
