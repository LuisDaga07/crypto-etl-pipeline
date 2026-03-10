"""
etl/extract.py
Extrae datos de precios y métricas desde la API de CoinGecko.
Maneja rate limiting, reintentos y errores de red.
"""
import time
import requests
from datetime import datetime, timezone
from loguru import logger
from config.settings import COINGECKO_BASE_URL, COINGECKO_API_KEY, TARGET_COINS, VS_CURRENCY


def _get_headers() -> dict:
    headers = {"accept": "application/json"}
    if COINGECKO_API_KEY:
        headers["x-cg-demo-api-key"] = COINGECKO_API_KEY
    return headers


def _request_with_retry(url: str, params: dict, retries: int = 3, backoff: float = 2.0) -> dict:
    """GET con reintentos exponenciales — patrón estándar para APIs con rate limit."""
    for attempt in range(1, retries + 1):
        try:
            response = requests.get(url, params=params, headers=_get_headers(), timeout=10)

            if response.status_code == 429:
                wait = backoff ** attempt
                logger.warning(f"Rate limit hit. Esperando {wait}s antes de reintentar...")
                time.sleep(wait)
                continue

            response.raise_for_status()
            return response.json()

        except requests.exceptions.RequestException as e:
            logger.error(f"Intento {attempt}/{retries} fallido: {e}")
            if attempt == retries:
                raise
            time.sleep(backoff ** attempt)


def extract_market_data(coins: list = None) -> list[dict]:
    """
    Extrae precios, market cap, volumen y variación de las últimas 24h
    para los coins configurados.

    Returns:
        Lista de dicts con datos crudos de mercado.
    """
    coins = coins or TARGET_COINS
    url = f"{COINGECKO_BASE_URL}/coins/markets"
    params = {
        "vs_currency": VS_CURRENCY,
        "ids": ",".join(coins),
        "order": "market_cap_desc",
        "per_page": len(coins),
        "page": 1,
        "sparkline": False,
        "price_change_percentage": "24h,7d",
    }

    logger.info(f"Extrayendo datos de mercado para: {coins}")
    data = _request_with_retry(url, params)

    # Agregar timestamp de extracción
    extracted_at = datetime.now(timezone.utc).isoformat()
    for record in data:
        record["extracted_at"] = extracted_at

    logger.success(f"Extraídos {len(data)} registros desde CoinGecko")
    return data


def extract_coin_history(coin_id: str, days: int = 30) -> dict:
    """
    Extrae historial de precios de un coin para análisis de tendencias.

    Args:
        coin_id: ID del coin (ej: 'bitcoin')
        days: Número de días hacia atrás

    Returns:
        Dict con precios, market_caps y volumes históricos.
    """
    url = f"{COINGECKO_BASE_URL}/coins/{coin_id}/market_chart"
    params = {
        "vs_currency": VS_CURRENCY,
        "days": days,
        "interval": "daily",
    }

    logger.info(f"Extrayendo historial de {coin_id} ({days} días)")
    data = _request_with_retry(url, params)
    data["coin_id"] = coin_id
    data["extracted_at"] = datetime.now(timezone.utc).isoformat()

    return data
