from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from pathlib import Path

import snowflake.connector
from cryptography.hazmat.primitives import serialization

from dip.config import AppConfig, load_config
from dip.logging_setup import setup_logging
from dip.streaming.session import build_spark
from dip.warehouse import snowflake_sql as sql

log = logging.getLogger("dip.warehouse")

REQUIRED_ENV = ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PRIVATE_KEY_PATH")
EXPORT_DIR = Path("data_export/order_events_silver")


def connection_params(env: Mapping[str, str]) -> dict[str, str]:
    missing = [name for name in REQUIRED_ENV if not env.get(name)]
    if missing:
        raise ValueError(f"missing environment variables: {', '.join(missing)}")
    return {
        "account": env["SNOWFLAKE_ACCOUNT"],
        "user": env["SNOWFLAKE_USER"],
        "private_key_path": env["SNOWFLAKE_PRIVATE_KEY_PATH"],
        "role": env.get("SNOWFLAKE_ROLE", "DIP_ROLE"),
        "warehouse": env.get("SNOWFLAKE_WAREHOUSE", "DIP_WH"),
        "database": env.get("SNOWFLAKE_DATABASE", "DIP"),
    }


def _private_key_der(path: str) -> bytes:
    key = serialization.load_pem_private_key(Path(path).expanduser().read_bytes(), password=None)
    return key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def export_silver_parquet(cfg: AppConfig, export_dir: Path) -> int:
    """Write the silver Delta table to one Parquet file; return its row count."""
    spark = build_spark("dip-export", shuffle_partitions=cfg.spark.shuffle_partitions)
    try:
        spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        df = spark.read.format("delta").load(cfg.spark.silver_path)
        count = df.count()
        df.coalesce(1).write.mode("overwrite").parquet(str(export_dir))
        return count
    finally:
        spark.stop()


def load_to_snowflake(params: Mapping[str, str], export_dir: Path, expected_rows: int) -> int:
    conn = snowflake.connector.connect(
        account=params["account"],
        user=params["user"],
        private_key=_private_key_der(params["private_key_path"]),
        role=params["role"],
        warehouse=params["warehouse"],
        database=params["database"],
    )
    try:
        cur = conn.cursor()
        for statement in sql.SETUP_STATEMENTS:
            cur.execute(statement)
        cur.execute(sql.create_table_sql())
        cur.execute(f"REMOVE @{sql.RAW_SCHEMA}.{sql.STAGE}")
        cur.execute(
            f"PUT 'file://{export_dir.resolve()}/*.parquet' @{sql.RAW_SCHEMA}.{sql.STAGE} "
            "AUTO_COMPRESS = FALSE OVERWRITE = TRUE"
        )
        cur.execute(sql.copy_sql())
        cur.execute(f"SELECT COUNT(*) FROM {sql.RAW_SCHEMA}.{sql.RAW_TABLE}")
        loaded = int(cur.fetchone()[0])
    finally:
        conn.close()
    if loaded != expected_rows:
        raise RuntimeError(f"row count mismatch: exported {expected_rows}, loaded {loaded}")
    return loaded


def main() -> None:
    setup_logging()
    params = connection_params(os.environ)
    cfg = load_config()
    log.info("exporting silver from %s", cfg.spark.silver_path)
    expected = export_silver_parquet(cfg, EXPORT_DIR)
    log.info("exported %d rows; loading into Snowflake", expected)
    loaded = load_to_snowflake(params, EXPORT_DIR, expected)
    log.info("loaded %d rows into %s.%s", loaded, sql.RAW_SCHEMA, sql.RAW_TABLE)


if __name__ == "__main__":
    main()
