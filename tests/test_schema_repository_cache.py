from unittest.mock import MagicMock

from src.adapters.dynamodb.schema_repository import (
    DynamoDBConfigurationRepository,
)
from src.infrastructure.cache import TableConfigCache


def test_table_config_is_read_from_cache():
    dynamodb = MagicMock()

    table_config = MagicMock()
    schema_config = MagicMock()

    dynamodb.Table.side_effect = [
        table_config,
        schema_config,
    ]

    table_config.get_item.return_value = {
        "Item": {
            "source": "mysql",
            "schema_table": (
                "mysql#app_bim_prod_1#interop_trx"
            ),
            "silver_table": "payments-interop-trx",
            "active_version": 1,
            "enabled": True,
        }
    }

    schema_config.query.return_value = {
        "Items": [
            {
                "table_key": (
                    "mysql#app_bim_prod_1#interop_trx"
                ),
                "version_column": "1#id",
                "column": "id",
                "data_type": "int",
                "lake_data_type": "int",
                "key": True,
                "version": 1,
                "enabled": True,
            },
            {
                "table_key": (
                    "mysql#app_bim_prod_1#interop_trx"
                ),
                "version_column": "1#comentario",
                "column": "comentario",
                "data_type": "string",
                "lake_data_type": "string",
                "key": False,
                "version": 1,
                "enabled": True,
            },
        ]
    }

    cache = TableConfigCache()

    repository = DynamoDBConfigurationRepository(
        table_config_table="table-config",
        schema_config_table="schema-config",
        dynamodb_resource=dynamodb,
        cache=cache,
    )

    first_result = repository.get_table_config(
        source="mysql",
        schema="app_bim_prod_1",
        table="interop_trx",
    )

    second_result = repository.get_table_config(
        source="mysql",
        schema="app_bim_prod_1",
        table="interop_trx",
    )

    assert first_result == second_result
    assert first_result.silver_table == "payments-interop-trx"

    table_config.get_item.assert_called_once()

    schema_config.query.assert_called_once()
