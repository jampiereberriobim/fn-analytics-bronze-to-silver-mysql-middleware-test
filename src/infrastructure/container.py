from __future__ import annotations

from src.adapters.dynamodb.schema_repository import (
    DynamoDBConfigurationRepository,
)
from src.adapters.iceberg.silver_storage import IcebergSilverStorage
from src.adapters.s3.bronze_reader import S3BronzeReader
from src.application.process_bronze_batch import ProcessBronzeBatch
from src.infrastructure.boto3_clients import (
    get_dynamodb_resource,
    get_s3_client,
)
from src.infrastructure.cache import TableConfigCache
from src.infrastructure.settings import (
    ICEBERG_CATALOG_NAME,
    ICEBERG_DATABASE,
    ICEBERG_WAREHOUSE,
    SCHEMA_CONFIG_TABLE,
    SOURCE,
    TABLE_CONFIG_TABLE,
)


def build_processor() -> ProcessBronzeBatch:
    s3_client = get_s3_client()
    dynamodb = get_dynamodb_resource()

    bronze_reader = S3BronzeReader(
        s3_client=s3_client,
    )

    table_config_cache = TableConfigCache()

    configuration_repository = DynamoDBConfigurationRepository(
        table_config_table=TABLE_CONFIG_TABLE,
        schema_config_table=SCHEMA_CONFIG_TABLE,
        dynamodb_resource=dynamodb,
        cache=table_config_cache,
    )

    silver_storage = IcebergSilverStorage(
        catalog_name=ICEBERG_CATALOG_NAME,
        database=ICEBERG_DATABASE,
        warehouse=ICEBERG_WAREHOUSE,
    )

    return ProcessBronzeBatch(
        bronze_reader=bronze_reader,
        configuration_repository=configuration_repository,
        silver_storage=silver_storage,
        source=SOURCE,
    )