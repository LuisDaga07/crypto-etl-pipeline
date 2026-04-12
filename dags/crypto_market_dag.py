"""
dags/crypto_market_dag.py
DAG principal que orquesta el pipeline ETL de datos de crypto.
Se ejecuta diariamente a las 8:00 AM UTC.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago
from loguru import logger

# Importar módulos ETL
import sys
sys.path.insert(0, "/opt/airflow")

from etl.extract import extract_market_data
from etl.transform import transform_market_data
from etl.load import load_raw_to_s3, load_processed_to_s3, load_to_postgres
from config.settings import TARGET_COINS

# ── Configuración del DAG ─────────────────────────────
DEFAULT_ARGS = {
    "owner":            "luis_garcia",
    "depends_on_past":  False,
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          3,
    "retry_delay":      timedelta(minutes=5),
    "retry_exponential_backoff": True,
}


# ── Funciones de cada tarea ───────────────────────────

def task_extract(**context) -> None:
    """Extrae datos desde CoinGecko y los guarda en XCom + S3 raw."""
    raw_data = extract_market_data(TARGET_COINS)

    # Guardar en S3 raw (data lake - zona cruda)
    s3_key = load_raw_to_s3(raw_data, dataset_name="market_data")

    # Pasar datos a la siguiente tarea via XCom
    context["task_instance"].xcom_push(key="raw_data", value=raw_data)
    context["task_instance"].xcom_push(key="s3_raw_key", value=s3_key)

    logger.info(f"Extract completado. Raw key: {s3_key}")


def task_transform(**context) -> None:
    raw_data = context["task_instance"].xcom_pull(
        task_ids="extract_market_data", key="raw_data"
    )

    df = transform_market_data(raw_data)

    # Convertir todas las columnas datetime a string para XCom
    for col in df.select_dtypes(include=["datetime64[ns, UTC]", "datetimetz"]).columns:
        df[col] = df[col].astype(str)

    context["task_instance"].xcom_push(
        key="processed_data",
        value=df.to_dict(orient="records")
    )

    logger.info(f"Transform completado: {len(df)} registros procesados")


def task_load_s3(**context) -> None:
    """Carga datos procesados a S3 en formato Parquet."""
    import pandas as pd

    records = context["task_instance"].xcom_pull(
        task_ids="transform_market_data", key="processed_data"
    )
    df = pd.DataFrame(records)

    s3_key = load_processed_to_s3(df, dataset_name="market_data")
    logger.info(f"S3 processed key: {s3_key}")


def task_load_postgres(**context) -> None:
    """Carga datos procesados a RDS PostgreSQL con upsert."""
    import pandas as pd

    records = context["task_instance"].xcom_pull(
        task_ids="transform_market_data", key="processed_data"
    )
    df = pd.DataFrame(records)

    count = load_to_postgres(df, table="crypto_market_daily")
    logger.info(f"PostgreSQL: {count} registros upserted")


def task_quality_check(**context) -> None:
    """Verifica que los datos cargados son consistentes."""
    from sqlalchemy import create_engine, text
    from config.settings import DATABASE_URL

    engine = create_engine(DATABASE_URL)
    with engine.connect() as conn:
        result = conn.execute(text("""
            SELECT COUNT(*) as total,
                   COUNT(DISTINCT coin_id) as coins,
                   MIN(price_usd) as min_price,
                   MAX(price_usd) as max_price
            FROM crypto_market_daily
            WHERE extracted_at::date = CURRENT_DATE
        """)).fetchone()

        logger.info(f"Quality check — registros hoy: {result.total}, coins: {result.coins}")

        if result.total == 0:
            raise ValueError("Quality check fallido: 0 registros cargados hoy")
        if result.min_price <= 0:
            raise ValueError("Quality check fallido: precios negativos o cero detectados")

    logger.success("Quality check pasado correctamente")


# ── Definición del DAG ────────────────────────────────
with DAG(
    dag_id="crypto_market_etl",
    description="Pipeline ETL diario de datos de mercado crypto desde CoinGecko",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 8 * * *",   # 8:00 AM UTC todos los días
    start_date=days_ago(1),
    catchup=False,
    tags=["crypto", "etl", "data-engineering", "s3", "postgres"],
) as dag:

    start = EmptyOperator(task_id="start")

    extract = PythonOperator(
        task_id="extract_market_data",
        python_callable=task_extract,
    )

    transform = PythonOperator(
        task_id="transform_market_data",
        python_callable=task_transform,
    )

    load_s3 = PythonOperator(
        task_id="load_to_s3_processed",
        python_callable=task_load_s3,
    )

    load_pg = PythonOperator(
        task_id="load_to_postgres",
        python_callable=task_load_postgres,
    )

    quality = PythonOperator(
        task_id="quality_check",
        python_callable=task_quality_check,
    )

    end = EmptyOperator(task_id="end")

    # ── Flujo del pipeline ────────────────────────────
    start >> extract >> transform >> [load_s3, load_pg] >> quality >> end
