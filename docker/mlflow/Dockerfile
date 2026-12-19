# MLflow tracking server: metadata in PostgreSQL, artifacts in MinIO.
FROM python:3.12.16-slim

ENV PIP_NO_CACHE_DIR=1 PYTHONUNBUFFERED=1
RUN python -m pip install "mlflow==3.18.2" "psycopg2-binary==2.9.13" "boto3>=1.42,<2"

EXPOSE 5000
