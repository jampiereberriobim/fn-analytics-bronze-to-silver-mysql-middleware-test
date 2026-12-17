from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any

import boto3
import pyarrow as pa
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

        if not records:
            return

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

        rows = []

        for record in records:

            operation = str(
                record.get(
                    "_operation",
                    "",
                )
            ).lower()

            if operation not in {
                "insert",
                "update",
                "delete",
            }:

                logger.warning(
                    "Unsupported operation ignored: "
                    "schema=%s table=%s operation=%s",
                    schema,
                    table,
                    operation,
                )

                continue

            row = dict(record)

            row.pop(
                "_operation",
                None,
            )

            row.pop(
                "_schema_version",
                None,
            )

            row.pop(
                "_event_timestamp",
                None,
            )

            row.pop(
                "_transaction_id",
                None,
            )

            row.pop(
                "_sequence_number",
                None,
            )

            row["flag_eliminado"] = (
                "S"
                if operation == "delete"
                else "N"
            )

            row["datalake_operation"] = operation

            event_timestamp = record.get(
                "_event_timestamp"
            )

            if event_timestamp:
                row[
                    "datalake_operation_timestamp"
                ] = self._parse_timestamp(
                    event_timestamp
                )
            else:
                row[
                    "datalake_operation_timestamp"
                ] = datetime.now(
                    timezone.utc
                )

            transaction_id = record.get(
                "_transaction_id"
            )

            row[
                "datalake_transaction_id"
            ] = (
                str(transaction_id)
                if transaction_id is not None
                else None
            )

            sequence_number = record.get(
                "_sequence_number"
            )

            row[
                "datalake_sequence_number"
            ] = (
                str(sequence_number)
                if sequence_number is not None
                else None
            )

            row[
                "datalake_schema_version"
            ] = str(
                record.get(
                    "_schema_version",
                    schema_version,
                )
            )

            rows.append(row)

        if not rows:

            logger.info(
                "No valid records to upsert: "
                "schema=%s table=%s silver_table=%s",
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

                arrow_table = (
                    self._build_arrow_table(
                        rows,
                        iceberg_table,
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

    @staticmethod
    def _build_arrow_table(
        rows,
        iceberg_table,
    ):

        arrow_schema = (
            iceberg_table
            .schema()
            .as_arrow()
        )

        return pa.Table.from_pylist(
            rows,
            schema=arrow_schema,
        )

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
