from __future__ import annotations

import os


SOURCE = os.environ.get(
    "SOURCE"
)

SILVER_BUCKET = os.environ.get(
    "SILVER_BUCKET"
)

ICEBERG_DATABASE = os.environ.get(
    "ICEBERG_DATABASE",
    "analytics_silver",
)

TABLE_CONFIG_TABLE = os.environ.get(
    "TABLE_CONFIG_TABLE"
)

SCHEMA_CONFIG_TABLE = os.environ.get(
    "SCHEMA_CONFIG_TABLE"
)


ICEBERG_CATALOG_NAME = os.environ.get(
    "ICEBERG_CATALOG_NAME",
    "glue_catalog",
)

ICEBERG_WAREHOUSE = os.environ.get(
    "ICEBERG_WAREHOUSE",
)