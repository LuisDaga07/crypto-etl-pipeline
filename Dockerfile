FROM apache/airflow:2.8.1-python3.11
RUN pip install loguru boto3 pandas requests psycopg2-binary sqlalchemy s3fs python-dotenv