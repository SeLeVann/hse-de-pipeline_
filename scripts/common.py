"""Общие настройки: подключение к Postgres только из переменных окружения."""
import os
from pathlib import Path

import psycopg2

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.environ.get("DATA_DIR", PROJECT_ROOT / "sample_data" / "batches"))
SCHEMA_SQL = Path(os.environ.get("SCHEMA_SQL", PROJECT_ROOT / "sql" / "init" / "001_schema.sql"))


def connect():
    """Секреты не хранятся в коде: берём их из окружения (.env / Airflow env)."""
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
    )
