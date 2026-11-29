import pytest

from dip.streaming.schema import EVENT_SCHEMA
from dip.warehouse import snowflake_sql as sql
from dip.warehouse.load_snowflake import connection_params

LINEAGE_AND_DERIVED = {
    "KAFKA_PARTITION", "KAFKA_OFFSET", "KAFKA_TIMESTAMP",
    "INGESTED_AT", "EVENT_DATE", "ORDER_VALUE_MISSING",
}


def test_ddl_columns_match_silver_schema():
    expected = {field.name.upper() for field in EVENT_SCHEMA.fields} | LINEAGE_AND_DERIVED
    assert {name for name, _ in sql.RAW_COLUMNS} == expected


def test_ddl_has_no_duplicate_columns():
    names = [name for name, _ in sql.RAW_COLUMNS]
    assert len(names) == len(set(names))


def test_create_table_targets_raw_table():
    statement = sql.create_table_sql()
    assert statement.startswith("CREATE OR REPLACE TABLE RAW.ORDER_EVENTS_SILVER")
    assert "EVENT_ID VARCHAR" in statement


def test_copy_matches_columns_case_insensitively():
    assert "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE" in sql.copy_sql()


def test_connection_params_defaults():
    params = connection_params({
        "SNOWFLAKE_ACCOUNT": "org-acct",
        "SNOWFLAKE_USER": "u",
        "SNOWFLAKE_PRIVATE_KEY_PATH": "/k.p8",
    })
    assert (params["role"], params["warehouse"], params["database"]) == ("DIP_ROLE", "DIP_WH", "DIP")


def test_connection_params_reports_all_missing():
    with pytest.raises(ValueError) as exc:
        connection_params({})
    for name in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PRIVATE_KEY_PATH"):
        assert name in str(exc.value)
