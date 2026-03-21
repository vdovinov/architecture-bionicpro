# app/db/__init__.py
from app.db.clickhouse import clickhouse_client, init_database

__all__ = ["clickhouse_client", "init_database"]