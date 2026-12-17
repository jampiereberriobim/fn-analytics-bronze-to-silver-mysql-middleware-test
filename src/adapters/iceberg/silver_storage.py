from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any

import boto3
import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import CommitFailedException

from src.infrastructure.logger import logger
from src.ports.silver_storage import SilverStorage


MAX_COMMIT_RETRIES = 3
COMMIT_RETRY_BASE_DELAY_SECONDS = 1


class IcebergSilverStorage(SilverStorage):

    def __init__(
        self,
        catalog_name: str,
        database: str,
        warehouse: str | None = None,
        region: str = "us-east-1",
    ) -> None:

        session = boto3.Session(
            region_name=region
        )

        credentials = session.get_credentials()

        if credentials is None:
            raise RuntimeError(
                "AWS credentials not available"
            )

        properties: dict[str, Any] = {
            "type": "glue",
            "region": region,
            "s3.access-key-id": credentials.access_key,
            "s3.secret-access-key": credentials.secret_key,
            "s3.session-token": credentials.token,
            "s3.region": region,
        }

        if warehouse:
            properties["warehouse"] = warehouse

        self._catalog = load_catalog(
            catalog_name,
            **properties,
        )

        self._database = database

    def upsert_batch(
        self,
        records,
        source,
        schema,
        table,
        silver_table,
        schema_version,
        join_cols,
    ) -> None:

        table_name = str(silver_table).strip()

        if not table_name:
            raise ValueError(
                "silver_table must be a non-empty table name"
            )

        join_cols = list(dict.fromkeys(
            str(column).strip()
            for column in join_cols
            if str(column).strip()
        ))

        if not join_cols:
            raise ValueError("join_cols must contain at least one primary key")

        if not isinstance(records, pa.Table):
            raise TypeError("records must be a pyarrow.Table")

        if "_operation" not in records.column_names:
            raise ValueError("Arrow batch is missing _operation column")

        operations = pc.utf8_lower(pc.cast(records["_operation"], pa.string()))
        valid_mask = pc.is_in(
            operations,
            value_set=pa.array(["delete", "insert", "update"]),
        )
        records = records.filter(valid_mask)

        if records.num_rows == 0:
            logger.info(
                "No valid records to upsert: schema=%s table=%s silver_table=%s",
                schema,
                table,
                table_name,
            )
            return

        for attempt in range(
            1,
            MAX_COMMIT_RETRIES + 1,
        ):

            try:

                logger.info(
                    "Loading Iceberg table: "
                    "database=%s silver_table=%s "
                    "source_schema=%s source_table=%s "
                    "attempt=%s/%s",
                    self._database,
                    table_name,
                    schema,
                    table,
                    attempt,
                    MAX_COMMIT_RETRIES,
                )

                iceberg_table = (
                    self._catalog.load_table(
                        (
                            self._database,
                            table_name,
                        )
                    )
                )

                target_schema = iceberg_table.schema().as_arrow()
                missing_keys = [
                    key for key in join_cols
                    if key not in records.column_names or key not in target_schema.names
                ]
                if missing_keys:
                    raise ValueError(f"Configured merge keys missing from source or Iceberg schema: {missing_keys}")

                arrow_table = (
                    self._build_arrow_table(
                        records,
                        iceberg_table,
                        schema_version,
                    )
                )

                result = iceberg_table.upsert(
                    arrow_table,
                    join_cols=join_cols,
                    when_matched_update_all=True,
                    when_not_matched_insert_all=True,
                )

                logger.info(
                    "Iceberg upsert completed: "
                    "database=%s silver_table=%s "
                    "rows_updated=%s "
                    "rows_inserted=%s "
                    "attempt=%s",
                    self._database,
                    table_name,
                    result.rows_updated,
                    result.rows_inserted,
                    attempt,
                )

                return

            except CommitFailedException as exc:

                if attempt >= MAX_COMMIT_RETRIES:

                    logger.error(
                        "Iceberg commit failed after "
                        "all retries: "
                        "database=%s silver_table=%s "
                        "attempts=%s error=%s",
                        self._database,
                        table_name,
                        MAX_COMMIT_RETRIES,
                        str(exc),
                    )

                    raise

                delay = (
                    COMMIT_RETRY_BASE_DELAY_SECONDS
                    * (2 ** (attempt - 1))
                )

                logger.warning(
                    "Iceberg concurrent commit detected. "
                    "Retrying: database=%s silver_table=%s "
                    "attempt=%s/%s delay=%ss "
                    "error=%s",
                    self._database,
                    table_name,
                    attempt,
                    MAX_COMMIT_RETRIES,
                    delay,
                    str(exc),
                )

                time.sleep(delay)

    @classmethod
    def _build_arrow_table(
        cls,
        records: pa.Table,
        iceberg_table,
        schema_version: int,
    ) -> pa.Table:

        arrow_schema = iceberg_table.schema().as_arrow()
        operations = [
            str(value).lower()
            for value in records["_operation"].to_pylist()
        ]

        event_timestamps = records["_event_timestamp"].to_pylist() if "_event_timestamp" in records.column_names else [None] * records.num_rows
        transaction_ids = records["_transaction_id"].to_pylist() if "_transaction_id" in records.column_names else [None] * records.num_rows
        sequence_numbers = records["_sequence_number"].to_pylist() if "_sequence_number" in records.column_names else [None] * records.num_rows
        schema_versions = records["_schema_version"].to_pylist() if "_schema_version" in records.column_names else [schema_version] * records.num_rows

        now = datetime.now(timezone.utc)
        metadata = {
            "flag_eliminado": [
                "S" if operation == "delete" else "N"
                for operation in operations
            ],
            "datalake_operation": operations,
            "datalake_operation_timestamp": [
                cls._parse_timestamp(value) if value else now
                for value in event_timestamps
            ],
            "datalake_transaction_id": [
                str(value) if value is not None else None
                for value in transaction_ids
            ],
            "datalake_sequence_number": [
                str(value) if value is not None else None
                for value in sequence_numbers
            ],
            "datalake_schema_version": [
                str(value if value is not None else schema_version)
                for value in schema_versions
            ],
        }

        arrays = []
        for field in arrow_schema:
            if field.name in metadata:
                array = pa.array(metadata[field.name], type=field.type)
            elif field.name in records.column_names:
                array = records[field.name].combine_chunks()
                if array.type != field.type:
                    array = array.cast(field.type, safe=False)
            else:
                array = pa.nulls(records.num_rows, type=field.type)
            arrays.append(array)

        return pa.Table.from_arrays(arrays, schema=arrow_schema)

    @staticmethod
    def _parse_timestamp(value):

        if isinstance(
            value,
            datetime,
        ):
            return value

        timestamp = str(value)

        if timestamp.endswith("Z"):
            timestamp = (
                timestamp[:-1]
                + "+00:00"
            )

        return datetime.fromisoformat(
            timestamp
        )
