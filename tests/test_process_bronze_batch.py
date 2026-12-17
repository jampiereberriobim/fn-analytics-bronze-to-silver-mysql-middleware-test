from unittest.mock import MagicMock

import pyarrow as pa

from src.application.process_bronze_batch import ProcessBronzeBatch
from src.domain.models import ColumnConfig, TableConfig


def build_table_config() -> TableConfig:
    return TableConfig(
        source="mysql",
        schema="app_bim_prod_1",
        table="interop_trx",
        silver_table="payments-interop-trx",
        schema_version=1,
        columns=(
            ColumnConfig(
                column="id",
                data_type="int",
                lake_data_type="int",
                key=True,
                schema_version=1,
                enabled=True,
            ),
        ),
    )


def build_message():
    return type(
        "BronzeMessage",
        (),
        {
            "bronze_path": (
                "s3://qa-lakehouse-bronze-zone-992382450203/"
                "source=mysql/"
                "schema=app_bim_prod_1/"
                "table=interop_trx/"
                "year=2026/month=09/day=02/"
                "batch-test.parquet"
            ),
            "source": "mysql",
            "schema": "app_bim_prod_1",
            "table": "interop_trx",
            "schema_version": 1,
        },
    )()


def build_record(operation: str = "insert") -> dict:
    return {
        "id": 1303731,
        "comentario": "PRUEBA",
        "_operation": operation,
        "_schema_version": 1,
        "_event_timestamp": "2026-09-02T23:00:00.000000Z",
        "_transaction_id": 123456789,
        "_sequence_number": "999999999",
    }


def build_processor():
    bronze_reader = MagicMock()
    configuration_repository = MagicMock()
    silver_storage = MagicMock()

    configuration_repository.get_table_config.return_value = (
        build_table_config()
    )

    processor = ProcessBronzeBatch(
        bronze_reader=bronze_reader,
        configuration_repository=configuration_repository,
        silver_storage=silver_storage,
        source="mysql",
    )

    return (
        processor,
        bronze_reader,
        configuration_repository,
        silver_storage,
    )


def test_process_bronze_batch():
    (
        processor,
        bronze_reader,
        configuration_repository,
        silver_storage,
    ) = build_processor()

    records = pa.Table.from_pylist([build_record("insert")])

    bronze_reader.read.return_value = records

    message = build_message()

    processor.execute(message)

    bronze_reader.read.assert_called_once_with(
        bucket="qa-lakehouse-bronze-zone-992382450203",
        key=(
            "source=mysql/"
            "schema=app_bim_prod_1/"
            "table=interop_trx/"
            "year=2026/month=09/day=02/"
            "batch-test.parquet"
        ),
    )

    configuration_repository.get_table_config.assert_called_once_with(
        source="mysql",
        schema="app_bim_prod_1",
        table="interop_trx",
    )

    silver_storage.upsert_batch.assert_called_once()
    call = silver_storage.upsert_batch.call_args
    assert call.kwargs["records"].to_pylist() == records.to_pylist()
    assert call.kwargs["source"] == "mysql"
    assert call.kwargs["schema"] == "app_bim_prod_1"
    assert call.kwargs["table"] == "interop_trx"
    assert call.kwargs["silver_table"] == "payments-interop-trx"
    assert call.kwargs["schema_version"] == 1
    assert call.kwargs["join_cols"] == ["id"]


def test_process_bronze_batch_with_empty_records():
    (
        processor,
        bronze_reader,
        configuration_repository,
        silver_storage,
    ) = build_processor()

    bronze_reader.read.return_value = pa.table({"id": pa.array([], type=pa.int64()), "_operation": pa.array([], type=pa.string())})

    message = build_message()

    processor.execute(message)

    bronze_reader.read.assert_called_once_with(
        bucket="qa-lakehouse-bronze-zone-992382450203",
        key=(
            "source=mysql/"
            "schema=app_bim_prod_1/"
            "table=interop_trx/"
            "year=2026/month=09/day=02/"
            "batch-test.parquet"
        ),
    )

    configuration_repository.get_table_config.assert_not_called()

    silver_storage.upsert_batch.assert_not_called()
