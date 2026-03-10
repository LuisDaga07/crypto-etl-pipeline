# 🚀 Crypto ETL Pipeline

Pipeline de ingeniería de datos end-to-end que extrae datos de mercado de criptomonedas desde la API de CoinGecko, los transforma y los carga en un data lake en AWS S3 y una base de datos PostgreSQL en AWS RDS, orquestado con Apache Airflow.

![CI/CD](https://github.com/LuisDaga07/crypto-etl-pipeline/actions/workflows/ci.yml/badge.svg)
![Python](https://img.shields.io/badge/Python-3.11-blue)
![Airflow](https://img.shields.io/badge/Airflow-2.8.1-red)
![AWS](https://img.shields.io/badge/AWS-S3%20%7C%20RDS%20%7C%20Glue%20%7C%20Athena-orange)

---

## 🏗️ Arquitectura

```
CoinGecko API (Free Tier)
        │
        ▼
┌─────────────────┐
│  Apache Airflow │  ← Orquestación & scheduling diario (8:00 AM UTC)
│  (Docker local) │
└────────┬────────┘
         │
    ┌────▼────┐
    │ Extract │  ← requests + retry exponencial + rate limit handling
    └────┬────┘
         │ raw JSON
    ┌────▼────┐
    │Transform│  ← pandas: limpieza, normalización, columnas calculadas
    └────┬────┘
         │
    ┌────┴──────────────┐
    │                   │
    ▼                   ▼
AWS S3 (Data Lake)   AWS RDS PostgreSQL
raw/   → JSON        crypto_market_daily
processed/ → Parquet (upsert idempotente)
    │
    ▼
AWS Glue Crawler
    │
    ▼
Amazon Athena  ← SQL analítico sobre S3
```

---

## ⚙️ Stack Técnico

| Capa | Tecnología |
|------|-----------|
| Orquestación | Apache Airflow 2.8.1 |
| ETL | Python 3.11 · pandas · requests |
| Data Lake | AWS S3 (JSON raw + Parquet processed) |
| Base de datos | AWS RDS PostgreSQL 15 |
| Queries analíticas | AWS Glue + Amazon Athena |
| Contenerización | Docker · Docker Compose |
| CI/CD | GitHub Actions |
| Testing | pytest · moto (mock AWS) |
| Logging | loguru |

---

## 📁 Estructura del Proyecto

```
crypto-etl-pipeline/
├── dags/
│   └── crypto_market_dag.py    # DAG principal de Airflow
├── etl/
│   ├── extract.py              # Extracción desde CoinGecko API
│   ├── transform.py            # Transformación y limpieza con pandas
│   └── load.py                 # Carga a S3 y PostgreSQL
├── config/
│   └── settings.py             # Configuración centralizada
├── sql/
│   └── init.sql                # Esquema de base de datos + vistas
├── tests/
│   └── test_etl.py             # Tests unitarios con moto (mock S3)
├── .github/workflows/
│   └── ci.yml                  # Pipeline CI/CD con GitHub Actions
├── docker-compose.yml          # Airflow + PostgreSQL local
├── .env.example                # Variables de entorno requeridas
└── requirements.txt
```

---

## 🚀 Cómo ejecutar localmente

### 1. Clonar y configurar variables de entorno
```bash
git clone https://github.com/LuisDaga07/crypto-etl-pipeline.git
cd crypto-etl-pipeline
cp .env.example .env
# Editar .env con tus credenciales de AWS
```

### 2. Levantar con Docker Compose
```bash
docker-compose up -d
```

### 3. Acceder a Airflow
```
URL:      http://localhost:8080
Usuario:  admin
Password: admin
```

### 4. Activar el DAG
En la UI de Airflow, activar `crypto_market_etl` y ejecutar manualmente o esperar el schedule diario.

### 5. Ejecutar tests
```bash
pip install -r requirements.txt
pytest tests/ -v --cov=etl
```

---

## ☁️ AWS Free Tier utilizado

| Servicio | Uso | Free Tier |
|----------|-----|-----------|
| S3 | Data lake (raw + processed) | 5 GB · 20K requests/mes |
| RDS PostgreSQL | Base de datos | 750 hrs · db.t3.micro |
| Glue Crawler | Catalogación de datos | 1M objetos/mes |
| Athena | Queries analíticas | 5 TB scanned/mes |

---

## 📊 Datos extraídos

Para cada coin (BTC, ETH, SOL, ADA, DOT):

- Precio actual en USD
- Market cap y ranking
- Volumen 24h
- Variación de precio (24h y 7d)
- High/Low 24h
- Distancia al ATH (All Time High)
- Ratio volumen/market cap

---

## 🔑 Patrones de ingeniería implementados

- **Idempotencia**: Upsert con `ON CONFLICT` — el pipeline puede correr múltiples veces sin duplicar datos
- **Retry con backoff exponencial**: Manejo de rate limits de la API
- **Data lake en capas**: raw (JSON) → processed (Parquet) siguiendo el patrón medallion
- **Mock testing**: Tests unitarios con `moto` que simulan S3 sin costos reales
- **CI/CD**: GitHub Actions valida tests, linting y sintaxis de DAGs en cada push

---

## 👨‍💻 Autor

**Luis Garcia** — Data Engineer | Python Developer  
[Portafolio](https://portafolio-olive-delta.vercel.app) · [GitHub](https://github.com/LuisDaga07) · [LinkedIn](https://www.linkedin.com/in/luis-garcia-84028b250/)
