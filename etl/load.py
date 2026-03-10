"""
etl/load.py
Carga datos transformados a S3 (data lake) y RDS PostgreSQL.
Implementa idempotencia con upsert para evitar duplicados.
"""
import io
import json
import boto3
import pandas as pd
from datetime import datetime, timezone
from sqlalchemy import create_engine, text
from loguru import logger
from config.settings import (
    S3_BUCKET_NAME, S3_RAW_PREFIX, S3_PROCESSED_PREFIX,
    DATABASE_URL, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_DEFAULT_REGION
)


# ── S3 ────────────────────────────────────────────────────────────────────────

def _get_s3_client():
    return boto3.client(
        "s3",
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name=AWS_DEFAULT_REGION,
    )


def load_raw_to_s3(raw_data: list[dict], dataset_name: str) -> str:
    """
    Carga datos crudos a S3 en formato JSON particionado por fecha.
    Patrón: raw/{dataset}/{year}/{month}/{day}/{timestamp}.json

    Returns:
        S3 key del archivo cargado
    """
    s3 = _get_s3_client()
    now = datetime.now(timezone.utc)
    partition = now.strftime("%Y/%m/%d")
    timestamp = now.strftime("%Y%m%d_%H%M%S")

    key = f"{S3_RAW_PREFIX}{dataset_name}/{partition}/{timestamp}.json"
    body = json.dumps(raw_data, default=str, ensure_ascii=False, indent=2)

    s3.put_object(
        Bucket=S3_BUCKET_NAME,
        Key=key,
        Body=body.encode("utf-8"),
        ContentType="application/json",
        Metadata={
            "dataset": dataset_name,
            "records": str(len(raw_data)),
            "extracted_at": now.isoformat(),
        }
    )

    logger.success(f"Raw data cargada en S3: s3://{S3_BUCKET_NAME}/{key}")
    return key


def load_processed_to_s3(df: pd.DataFrame, dataset_name: str) -> str:
    """
    Carga datos procesados a S3 en formato Parquet (optimizado para Athena/Glue).
    Patrón: processed/{dataset}/{year}/{month}/{day}/{timestamp}.parquet
    """
    s3 = _get_s3_client()
    now = datetime.now(timezone.utc)
    partition = now.strftime("%Y/%m/%d")
    timestamp = now.strftime("%Y%m%d_%H%M%S")

    key = f"{S3_PROCESSED_PREFIX}{dataset_name}/{partition}/{timestamp}.parquet"

    # Serializar a Parquet en memoria
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, engine="pyarrow")
    buffer.seek(0)

    s3.put_object(
        Bucket=S3_BUCKET_NAME,
        Key=key,
        Body=buffer.getvalue(),
        ContentType="application/octet-stream",
    )

    logger.success(f"Processed data cargada en S3: s3://{S3_BUCKET_NAME}/{key}")
    return key


# ── RDS PostgreSQL ─────────────────────────────────────────────────────────────

def _get_engine():
    return create_engine(DATABASE_URL, pool_pre_ping=True)


def load_to_postgres(df: pd.DataFrame, table: str) -> int:
    """
    Carga datos a PostgreSQL con upsert (INSERT ... ON CONFLICT DO UPDATE).
    Garantiza idempotencia — si el pipeline corre dos veces, no duplica datos.

    Returns:
        Número de registros insertados/actualizados
    """
    if df.empty:
        logger.warning(f"DataFrame vacío, nada que cargar en {table}")
        return 0

    engine = _get_engine()

    with engine.begin() as conn:
        # Cargar a tabla temporal
        temp_table = f"tmp_{table}_{datetime.now().strftime('%H%M%S')}"
        df.to_sql(temp_table, conn, if_exists="replace", index=False, method="multi")

        # Upsert: insertar o actualizar si ya existe el coin_id + fecha
        upsert_sql = f"""
            INSERT INTO {table}
            SELECT * FROM {temp_table}
            ON CONFLICT (coin_id, extracted_at::date)
            DO UPDATE SET
                price_usd             = EXCLUDED.price_usd,
                market_cap_usd        = EXCLUDED.market_cap_usd,
                volume_24h_usd        = EXCLUDED.volume_24h_usd,
                price_change_pct_24h  = EXCLUDED.price_change_pct_24h,
                price_change_pct_7d   = EXCLUDED.price_change_pct_7d,
                processed_at          = EXCLUDED.processed_at;

            DROP TABLE {temp_table};
        """
        conn.execute(text(upsert_sql))

    count = len(df)
    logger.success(f"Upsert completado en {table}: {count} registros")
    return count
