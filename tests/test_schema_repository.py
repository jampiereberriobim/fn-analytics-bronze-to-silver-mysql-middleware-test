from unittest.mock import MagicMock

import pytest

from src.adapters.dynamodb.schema_repository import (
    DynamoDBConfigurationRepository,
)
from src.domain.exceptions import SchemaConfigurationError


def build_repository():
    dynamodb = MagicMock()

    table_config = MagicMock()
    schema_config = MagicMock()

    dynamodb.Table.side_effect = [
        table_config,
        schema_config,
    ]

    repository = DynamoDBConfigurationRepository(
        table_config_table="table-config",
        schema_config_table="schema-config",
        dynamodb_resource=dynamodb,
    )

    return repository, table_config, schema_config


def test_get_table_config_returns_active_configuration():
    repository, table_config, schema_config = build_repository()

    table_config.get_item.return_value = {
        "Item": {
            "source": "mysql",
            "schema_table": "mysql#app_bim_prod_1#interop_trx",
            "silver_table": "payments-interop-trx",
            "active_version": 1,
            "enabled": True,
        }
    }

    schema_config.query.return_value = {
        "Items": [
            {
                "table_key": "mysql#app_bim_prod_1#interop_trx",
                "version_column": "1#comentario",
                "column": "comentario",
                "data_type": "string",
                "lake_data_type": "string",
                "key": False,
                "version": 1,
                "enabled": True,
            },
            {
                "table_key": "mysql#app_bim_prod_1#interop_trx",
                "version_column": "1#id",
                "column": "id",
                "data_type": "int",
                "lake_data_type": "int",
                "key": True,
                "version": 1,
                "enabled": True,
            },
        ]
    }

    result = repository.get_table_config(
        source="mysql",
        schema="app_bim_prod_1",
        table="interop_trx",
    )

    assert result.source == "mysql"
    assert result.schema == "app_bim_prod_1"
    assert result.table == "interop_trx"
    assert result.silver_table == "payments-interop-trx"
    assert result.schema_version == 1

    assert len(result.columns) == 2

    assert result.columns[0].column == "comentario"
    assert result.columns[0].key is False

    assert result.columns[1].column == "id"
    assert result.columns[1].key is True

    table_config.get_item.assert_called_once_with(
        Key={
            "source": "mysql",
            "schema_table": "mysql#app_bim_prod_1#interop_trx",
        }
    )


def test_get_table_config_raises_when_silver_table_is_missing():
    repository, table_config, _ = build_repository()

    table_config.get_item.return_value = {
        "Item": {
            "source": "mysql",
            "schema_table": "mysql#app_bim_prod_1#interop_trx",
            "active_version": 1,
            "enabled": True,
        }
    }

    with pytest.raises(
        SchemaConfigurationError,
        match="silver_table",
    ):
        repository.get_table_config(
            source="mysql",
            schema="app_bim_prod_1",
            table="interop_trx",
        )


def test_get_table_config_ignores_disabled_columns():
    repository, table_config, schema_config = build_repository()

    table_config.get_item.return_value = {
        "Item": {
            "source": "mysql",
            "schema_table": "mysql#app_bim_prod_1#interop_trx",
            "silver_table": "payments-interop-trx",
            "active_version": 1,
            "enabled": True,
        }
    }

    schema_config.query.return_value = {
        "Items": [
            {
                "table_key": "mysql#app_bim_prod_1#interop_trx",
                "version_column": "1#id",
                "column": "id",
                "data_type": "int",
                "lake_data_type": "int",
                "key": True,
                "version": 1,
                "enabled": True,
            },
            {
                "table_key": "mysql#app_bim_prod_1#interop_trx",
                "version_column": "1#comentario",
                "column": "comentario",
                "data_type": "string",
                "lake_data_type": "string",
                "key": False,
                "version": 1,
                "enabled": False,
            },
        ]
    }

    result = repository.get_table_config(
        source="mysql",
        schema="app_bim_prod_1",
        table="interop_trx",
    )

    assert len(result.columns) == 1
    assert result.columns[0].column == "id"


def test_get_table_config_raises_when_table_does_not_exist():
    repository, table_config, _ = build_repository()

    table_config.get_item.return_value = {}

    with pytest.raises(
        SchemaConfigurationError,
        match="No existe configuración",
    ):
        repository.get_table_config(
            source="mysql",
            schema="app_bim_prod_1",
            table="interop_trx",
        )


def test_get_table_config_raises_when_table_is_disabled():
    repository, table_config, _ = build_repository()

    table_config.get_item.return_value = {
        "Item": {
            "source": "mysql",
            "schema_table": "mysql#app_bim_prod_1#interop_trx",
            "active_version": 1,
            "enabled": False,
        }
    }

    with pytest.raises(
        SchemaConfigurationError,
        match="está deshabilitada",
    ):
        repository.get_table_config(
            source="mysql",
            schema="app_bim_prod_1",
            table="interop_trx",
        )


def test_get_table_config_raises_when_version_has_no_columns():
    repository, table_config, schema_config = build_repository()

    table_config.get_item.return_value = {
        "Item": {
            "source": "mysql",
            "schema_table": "mysql#app_bim_prod_1#interop_trx",
            "silver_table": "payments-interop-trx",
            "active_version": 1,
            "enabled": True,
        }
    }

    schema_config.query.return_value = {
        "Items": []
    }

    with pytest.raises(
        SchemaConfigurationError,
        match="No existen columnas",
    ):
        repository.get_table_config(
            source="mysql",
            schema="app_bim_prod_1",
            table="interop_trx",
        )
