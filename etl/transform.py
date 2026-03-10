"""
etl/transform.py
Limpia, normaliza y enriquece los datos crudos de CoinGecko.
Aplica reglas de calidad de datos antes de la carga.
"""
import pandas as pd
from datetime import datetime, timezone
from loguru import logger


REQUIRED_COLUMNS = [
    "id", "symbol", "name", "current_price", "market_cap",
    "total_volume", "price_change_percentage_24h", "extracted_at"
]


def transform_market_data(raw_data: list[dict]) -> pd.DataFrame:
    """
    Transforma datos crudos de mercado:
    - Selecciona y renombra columnas relevantes
    - Normaliza tipos de datos
    - Maneja valores nulos
    - Agrega columnas calculadas

    Args:
        raw_data: Lista de dicts crudos desde CoinGecko

    Returns:
        DataFrame limpio listo para cargar
    """
    if not raw_data:
        logger.warning("No hay datos para transformar")
        return pd.DataFrame()

    df = pd.DataFrame(raw_data)
    logger.info(f"Transformando {len(df)} registros...")

    # Seleccionar columnas relevantes
    columns_map = {
        "id":                            "coin_id",
        "symbol":                        "symbol",
        "name":                          "name",
        "current_price":                 "price_usd",
        "market_cap":                    "market_cap_usd",
        "market_cap_rank":               "market_cap_rank",
        "total_volume":                  "volume_24h_usd",
        "high_24h":                      "high_24h_usd",
        "low_24h":                       "low_24h_usd",
        "price_change_percentage_24h":   "price_change_pct_24h",
        "price_change_percentage_7d_in_currency": "price_change_pct_7d",
        "circulating_supply":            "circulating_supply",
        "ath":                           "all_time_high_usd",
        "ath_change_percentage":         "ath_change_pct",
        "extracted_at":                  "extracted_at",
    }

    # Solo tomar columnas que existen
    available = {k: v for k, v in columns_map.items() if k in df.columns}
    df = df[list(available.keys())].rename(columns=available)

    # Tipos de datos
    numeric_cols = [
        "price_usd", "market_cap_usd", "volume_24h_usd",
        "high_24h_usd", "low_24h_usd", "price_change_pct_24h",
        "price_change_pct_7d", "circulating_supply",
        "all_time_high_usd", "ath_change_pct"
    ]
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    # Normalizar strings
    df["symbol"] = df["symbol"].str.upper().str.strip()
    df["name"]   = df["name"].str.strip()

    # Columnas calculadas
    if "price_usd" in df.columns and "all_time_high_usd" in df.columns:
        df["pct_below_ath"] = ((df["all_time_high_usd"] - df["price_usd"]) / df["all_time_high_usd"] * 100).round(2)

    if "market_cap_usd" in df.columns and "volume_24h_usd" in df.columns:
        df["volume_to_mcap_ratio"] = (df["volume_24h_usd"] / df["market_cap_usd"]).round(6)

    # Timestamp procesado
    df["processed_at"] = datetime.now(timezone.utc).isoformat()
    df["extracted_at"] = pd.to_datetime(df["extracted_at"], utc=True)

    # Reporte de calidad
    null_counts = df.isnull().sum()
    if null_counts.any():
        logger.warning(f"Valores nulos detectados:\n{null_counts[null_counts > 0]}")

    logger.success(f"Transformación completa: {len(df)} registros, {len(df.columns)} columnas")
    return df


def transform_history_data(raw_history: dict) -> pd.DataFrame:
    """
    Transforma datos históricos de un coin en un DataFrame de series de tiempo.
    """
    coin_id     = raw_history.get("coin_id", "unknown")
    prices      = raw_history.get("prices", [])
    market_caps = raw_history.get("market_caps", [])
    volumes     = raw_history.get("total_volumes", [])

    df = pd.DataFrame(prices, columns=["timestamp_ms", "price_usd"])
    df["market_cap_usd"] = [x[1] for x in market_caps] if market_caps else None
    df["volume_usd"]     = [x[1] for x in volumes] if volumes else None
    df["coin_id"]        = coin_id
    df["date"]           = pd.to_datetime(df["timestamp_ms"], unit="ms", utc=True).dt.date
    df = df.drop(columns=["timestamp_ms"])

    logger.success(f"Historial transformado para {coin_id}: {len(df)} días")
    return df
