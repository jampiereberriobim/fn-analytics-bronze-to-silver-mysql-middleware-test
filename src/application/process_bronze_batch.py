from __future__ import annotations

from typing import Any

from src.domain.models import BronzeMessage
from src.infrastructure.logger import logger
from src.ports.bronze_reader import BronzeReader
from src.ports.configuration_repository import (
    ConfigurationRepository,
)
from src.ports.silver_storage import SilverStorage


class ProcessBronzeBatch:

    def __init__(
        self,
        bronze_reader: BronzeReader,
        configuration_repository: ConfigurationRepository,
        silver_storage: SilverStorage,
        source: str,
    ) -> None:

        self._bronze_reader = bronze_reader
        self._configuration_repository = (
            configuration_repository
        )
        self._silver_storage = silver_storage
        self._source = source

    def execute(
        self,
        message: BronzeMessage,
    ) -> None:

        logger.info(
            "Starting Bronze to Silver processing: "
            "source=%s schema=%s table=%s "
            "schema_version=%s bronze_path=%s",
            message.source,
            message.schema,
            message.table,
            message.schema_version,
            message.bronze_path,
        )

        # ----------------------------------------------
        # 1. Obtener bucket y key
        # ----------------------------------------------

        bucket, key = self._parse_s3_path(
            message.bronze_path
        )

        # ----------------------------------------------
        # 2. Leer Bronze
        # ----------------------------------------------

        records = self._bronze_reader.read(
            bucket=bucket,
            key=key,
        )

        if not records:

            logger.info(
                "Bronze batch contains no records: "
                "bronze_path=%s",
                message.bronze_path,
            )

            return

        logger.info(
            "Bronze batch loaded: "
            "records=%s schema=%s table=%s",
            len(records),
            message.schema,
            message.table,
        )

        # ----------------------------------------------
        # 3. Obtener configuración
        # ----------------------------------------------

        config = (
            self._configuration_repository
            .get_table_config(
                source=message.source,
                schema=message.schema,
                table=message.table,
            )
        )

        logger.info(
            "Table configuration loaded: "
            "schema=%s table=%s version=%s "
            "silver_table=%s",
            message.schema,
            message.table,
            config.schema_version,
            config.silver_table,
        )

        # ----------------------------------------------
        # 4. Validar operaciones
        # ----------------------------------------------

        valid_operations = {
            "insert",
            "update",
            "delete",
        }

        valid_records: list[
            dict[str, Any]
        ] = []

        for record in records:

            operation = str(
                record.get(
                    "_operation",
                    "",
                )
            ).lower()

            if operation not in valid_operations:

                logger.warning(
                    "Ignoring unsupported Bronze "
                    "operation: schema=%s table=%s "
                    "operation=%s",
                    message.schema,
                    message.table,
                    operation,
                )

                continue

            valid_records.append(
                record
            )

        if not valid_records:

            logger.info(
                "No valid CDC records to process: "
                "schema=%s table=%s",
                message.schema,
                message.table,
            )

            return

        # ----------------------------------------------
        # 5. Enviar cambios a Silver
        # ----------------------------------------------

        logger.info(
            "Applying Bronze changes to Silver: "
            "schema=%s table=%s silver_table=%s "
            "records=%s",
            message.schema,
            message.table,
            config.silver_table,
            len(valid_records),
        )

        join_cols = [
            column.column
            for column in config.columns
            if column.key and column.enabled
        ]

        if not join_cols:
            raise ValueError(
                f"No primary key configured for {message.source}.{message.schema}.{message.table}"
            )

        self._silver_storage.upsert_batch(
            records=valid_records,
            source=message.source,
            schema=message.schema,
            table=message.table,
            silver_table=config.silver_table,
            schema_version=config.schema_version,
            join_cols=join_cols,
        )

        logger.info(
            "Bronze to Silver processing completed: "
            "schema=%s table=%s silver_table=%s "
            "records=%s",
            message.schema,
            message.table,
            config.silver_table,
            len(valid_records),
        )

    @staticmethod
    def _parse_s3_path(
        path: str,
    ) -> tuple[str, str]:

        if not path.startswith(
            "s3://"
        ):

            raise ValueError(
                f"Invalid S3 path: {path}"
            )

        value = path[5:]

        bucket, separator, key = (
            value.partition("/")
        )

        if (
            not bucket
            or not separator
            or not key
        ):

            raise ValueError(
                f"Invalid S3 path: {path}"
            )

        return bucket, key
