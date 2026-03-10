"""
tests/test_etl.py
Tests unitarios para los módulos ETL.
Usa moto para simular AWS S3 sin costos reales.
"""
import json
import pytest
import boto3
import pandas as pd
from unittest.mock import patch, MagicMock
from moto import mock_s3
from datetime import datetime, timezone

# ── Fixtures ──────────────────────────────────────────

MOCK_RAW_DATA = [
    {
        "id": "bitcoin",
        "symbol": "btc",
        "name": "Bitcoin",
        "current_price": 65000.50,
        "market_cap": 1_280_000_000_000,
        "market_cap_rank": 1,
        "total_volume": 35_000_000_000,
        "high_24h": 66000.00,
        "low_24h": 64000.00,
        "price_change_percentage_24h": 1.25,
        "price_change_percentage_7d_in_currency": 3.80,
        "circulating_supply": 19_700_000,
        "ath": 73_750.00,
        "ath_change_percentage": -11.8,
        "extracted_at": datetime.now(timezone.utc).isoformat(),
    },
    {
        "id": "ethereum",
        "symbol": "eth",
        "name": "Ethereum",
        "current_price": 3500.00,
        "market_cap": 420_000_000_000,
        "market_cap_rank": 2,
        "total_volume": 18_000_000_000,
        "high_24h": 3600.00,
        "low_24h": 3400.00,
        "price_change_percentage_24h": -0.75,
        "price_change_percentage_7d_in_currency": 2.10,
        "circulating_supply": 120_000_000,
        "ath": 4878.26,
        "ath_change_percentage": -28.3,
        "extracted_at": datetime.now(timezone.utc).isoformat(),
    }
]


# ── Tests: Transform ──────────────────────────────────

class TestTransform:

    def test_transform_returns_dataframe(self):
        from etl.transform import transform_market_data
        df = transform_market_data(MOCK_RAW_DATA)
        assert isinstance(df, pd.DataFrame)
        assert len(df) == 2

    def test_transform_renames_columns(self):
        from etl.transform import transform_market_data
        df = transform_market_data(MOCK_RAW_DATA)
        assert "coin_id" in df.columns
        assert "price_usd" in df.columns
        assert "market_cap_usd" in df.columns
        # columna original no debe existir
        assert "current_price" not in df.columns

    def test_transform_normalizes_symbol(self):
        from etl.transform import transform_market_data
        df = transform_market_data(MOCK_RAW_DATA)
        assert df["symbol"].iloc[0] == "BTC"
        assert df["symbol"].iloc[1] == "ETH"

    def test_transform_calculates_pct_below_ath(self):
        from etl.transform import transform_market_data
        df = transform_market_data(MOCK_RAW_DATA)
        assert "pct_below_ath" in df.columns
        btc = df[df["coin_id"] == "bitcoin"].iloc[0]
        expected = round((73750 - 65000.50) / 73750 * 100, 2)
        assert abs(btc["pct_below_ath"] - expected) < 0.01

    def test_transform_empty_input(self):
        from etl.transform import transform_market_data
        df = transform_market_data([])
        assert df.empty

    def test_transform_adds_processed_at(self):
        from etl.transform import transform_market_data
        df = transform_market_data(MOCK_RAW_DATA)
        assert "processed_at" in df.columns
        assert df["processed_at"].notna().all()


# ── Tests: Extract (mock API) ─────────────────────────

class TestExtract:

    @patch("etl.extract.requests.get")
    def test_extract_market_data_success(self, mock_get):
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = MOCK_RAW_DATA
        mock_get.return_value = mock_response

        from etl.extract import extract_market_data
        result = extract_market_data(["bitcoin", "ethereum"])

        assert isinstance(result, list)
        assert len(result) == 2
        assert result[0]["id"] == "bitcoin"

    @patch("etl.extract.requests.get")
    def test_extract_adds_extracted_at(self, mock_get):
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = [MOCK_RAW_DATA[0].copy()]
        mock_get.return_value = mock_response

        from etl.extract import extract_market_data
        result = extract_market_data(["bitcoin"])
        assert "extracted_at" in result[0]

    @patch("etl.extract.requests.get")
    def test_extract_retries_on_rate_limit(self, mock_get):
        """Verifica que reintenta cuando recibe 429."""
        rate_limit_response = MagicMock()
        rate_limit_response.status_code = 429

        success_response = MagicMock()
        success_response.status_code = 200
        success_response.json.return_value = [MOCK_RAW_DATA[0]]

        mock_get.side_effect = [rate_limit_response, success_response]

        from etl.extract import extract_market_data
        with patch("etl.extract.time.sleep"):  # no esperar en tests
            result = extract_market_data(["bitcoin"])
        assert len(result) == 1


# ── Tests: Load S3 (mock AWS) ─────────────────────────

class TestLoadS3:

    @mock_s3
    def test_load_raw_to_s3(self):
        import os
        os.environ["AWS_ACCESS_KEY_ID"]     = "testing"
        os.environ["AWS_SECRET_ACCESS_KEY"] = "testing"
        os.environ["AWS_DEFAULT_REGION"]    = "us-east-1"

        # Crear bucket simulado
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="crypto-etl-datalake")

        from etl.load import load_raw_to_s3
        key = load_raw_to_s3(MOCK_RAW_DATA, "market_data")

        assert key.startswith("raw/market_data/")
        assert key.endswith(".json")

        # Verificar que el archivo existe en S3
        obj = s3.get_object(Bucket="crypto-etl-datalake", Key=key)
        content = json.loads(obj["Body"].read())
        assert len(content) == 2
