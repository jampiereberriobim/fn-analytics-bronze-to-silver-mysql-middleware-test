from __future__ import annotations

from typing import Any

import boto3
from boto3.dynamodb.conditions import Key

from src.domain.exceptions import SchemaConfigurationError
from src.domain.models import ColumnConfig, TableConfig
from src.infrastructure.cache import TableConfigCache
from src.infrastructure.logger import logger
from src.ports.configuration_repository import (
    ConfigurationRepository,
)


class DynamoDBConfigurationRepository(
    ConfigurationRepository
):

    def __init__(
        self,
        table_config_table: str,
        schema_config_table: str,
        dynamodb_resource: Any | None = None,
        cache: TableConfigCache | None = None,
    ) -> None:

        self._dynamodb = (
            dynamodb_resource
            if dynamodb_resource is not None
            else boto3.resource("dynamodb")
        )

        self._table_config = self._dynamodb.Table(
            table_config_table
        )

        self._schema_config = self._dynamodb.Table(
            schema_config_table
        )

        self._cache = cache

    def get_table_config(
        self,
        source: str,
        schema: str,
        table: str,
    ) -> TableConfig:

        logger.info(
            "Loading table configuration: "
            "source=%s schema=%s table=%s",
            source,
            schema,
            table,
        )

        cached_config = None

        if self._cache is not None:
            cached_config = self._cache.get(
                source=source,
                schema=schema,
                table=table,
            )

        if cached_config is not None:

            logger.info(
                "Table configuration cache hit: "
                "source=%s schema=%s table=%s "
                "silver_table=%s",
                source,
                schema,
                table,
                cached_config.silver_table,
            )

            return cached_config

        logger.info(
            "Table configuration cache miss: "
            "source=%s schema=%s table=%s",
            source,
            schema,
            table,
        )

        table_response = self._table_config.get_item(
            Key={
                "source": source,
                "schema_table": (
                    f"{source}#{schema}#{table}"
                ),
            }
        )

        table_item = table_response.get("Item")

        if not table_item:

            logger.error(
                "Table configuration not found: "
                "source=%s schema=%s table=%s",
                source,
                schema,
                table,
            )

            raise SchemaConfigurationError(
                f"No existe configuración "
                f"{source}.{schema}.{table}"
            )

        if not bool(
            table_item.get("enabled", True)
        ):

            logger.error(
                "Table configuration disabled: "
                "source=%s schema=%s table=%s",
                source,
                schema,
                table,
            )

            raise SchemaConfigurationError(
                f"La tabla {source}.{schema}.{table} "
                f"está deshabilitada"
            )

        silver_table = str(
            table_item.get("silver_table", "")
        ).strip()

        if not silver_table:

            logger.error(
                "Silver table name missing: "
                "source=%s schema=%s table=%s",
                source,
                schema,
                table,
            )

            raise SchemaConfigurationError(
                f"No está definido silver_table para "
                f"{source}.{schema}.{table}"
            )

        active_version = int(
            table_item["active_version"]
        )

        logger.info(
            "Active schema version found: "
            "source=%s schema=%s table=%s version=%s "
            "silver_table=%s",
            source,
            schema,
            table,
            active_version,
            silver_table,
        )

        table_key = (
            f"{source}#{schema}#{table}"
        )

        logger.info(
            "Loading schema columns: "
            "table_key=%s version=%s",
            table_key,
            active_version,
        )

        response = self._schema_config.query(
            KeyConditionExpression=(
                Key("table_key").eq(table_key)
                & Key("version_column").begins_with(
                    f"{active_version}#"
                )
            )
        )

        items = response.get("Items", [])

        while response.get("LastEvaluatedKey"):

            response = self._schema_config.query(
                KeyConditionExpression=(
                    Key("table_key").eq(table_key)
                    & Key("version_column").begins_with(
                        f"{active_version}#"
                    )
                ),
                ExclusiveStartKey=response[
                    "LastEvaluatedKey"
                ],
            )

            items.extend(
                response.get("Items", [])
            )

        if not items:

            logger.error(
                "Schema columns not found: "
                "source=%s schema=%s table=%s version=%s",
                source,
                schema,
                table,
                active_version,
            )

            raise SchemaConfigurationError(
                f"No existen columnas para "
                f"{source}.{schema}.{table} "
                f"version={active_version}"
            )

        columns = tuple(
            ColumnConfig(
                column=str(item["column"]),
                data_type=str(item["data_type"]),
                lake_data_type=str(
                    item["lake_data_type"]
                ),
                key=bool(
                    item.get("key", False)
                ),
                schema_version=int(
                    item["version"]
                ),
                enabled=bool(
                    item.get("enabled", True)
                ),
            )
            for item in items
            if bool(
                item.get("enabled", True)
            )
        )

        logger.info(
            "Schema configuration loaded: "
            "source=%s schema=%s table=%s "
            "version=%s columns=%s silver_table=%s",
            source,
            schema,
            table,
            active_version,
            len(columns),
            silver_table,
        )

        config = TableConfig(
            source=source,
            schema=schema,
            table=table,
            silver_table=silver_table,
            schema_version=active_version,
            columns=columns,
        )

        if self._cache is not None:
            self._cache.put(config)

        return config
