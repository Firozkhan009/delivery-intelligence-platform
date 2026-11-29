from __future__ import annotations

RAW_SCHEMA = "RAW"
RAW_TABLE = "ORDER_EVENTS_SILVER"
STAGE = "DIP_STAGE"
FILE_FORMAT = "PARQUET_FF"

# Must match the silver Delta table (EVENT_SCHEMA fields + lineage and derived columns).
RAW_COLUMNS: list[tuple[str, str]] = [
    ("SCHEMA_VERSION", "NUMBER"),
    ("EVENT_ID", "VARCHAR"),
    ("EVENT_TYPE", "VARCHAR"),
    ("EVENT_TIME", "TIMESTAMP_NTZ"),
    ("ORDER_ID", "VARCHAR"),
    ("CUSTOMER_ID", "VARCHAR"),
    ("RESTAURANT_ID", "VARCHAR"),
    ("CITY", "VARCHAR"),
    ("ZONE", "VARCHAR"),
    ("LAT", "FLOAT"),
    ("LON", "FLOAT"),
    ("CUISINE", "VARCHAR"),
    ("ITEMS_COUNT", "NUMBER"),
    ("ORDER_VALUE", "FLOAT"),
    ("CURRENCY", "VARCHAR"),
    ("PAYMENT_METHOD", "VARCHAR"),
    ("DISTANCE_KM", "FLOAT"),
    ("COURIER_ID", "VARCHAR"),
    ("KAFKA_PARTITION", "NUMBER"),
    ("KAFKA_OFFSET", "NUMBER"),
    ("KAFKA_TIMESTAMP", "TIMESTAMP_NTZ"),
    ("INGESTED_AT", "TIMESTAMP_NTZ"),
    ("EVENT_DATE", "DATE"),
    ("ORDER_VALUE_MISSING", "BOOLEAN"),
]

SETUP_STATEMENTS = [
    f"CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA}",
    f"CREATE FILE FORMAT IF NOT EXISTS {RAW_SCHEMA}.{FILE_FORMAT} TYPE = PARQUET USE_LOGICAL_TYPE = TRUE",
    f"CREATE STAGE IF NOT EXISTS {RAW_SCHEMA}.{STAGE} "
    f"FILE_FORMAT = (FORMAT_NAME = '{RAW_SCHEMA}.{FILE_FORMAT}')",
]


def create_table_sql() -> str:
    columns = ",\n    ".join(f"{name} {dtype}" for name, dtype in RAW_COLUMNS)
    return f"CREATE OR REPLACE TABLE {RAW_SCHEMA}.{RAW_TABLE} (\n    {columns}\n)"


def copy_sql() -> str:
    return (
        f"COPY INTO {RAW_SCHEMA}.{RAW_TABLE} FROM @{RAW_SCHEMA}.{STAGE} "
        f"FILE_FORMAT = (FORMAT_NAME = '{RAW_SCHEMA}.{FILE_FORMAT}') "
        "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE ON_ERROR = ABORT_STATEMENT"
    )
