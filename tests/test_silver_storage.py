from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest

from src.adapters.iceberg.silver_storage import IcebergSilverStorage


def build_record(
    operation: str,
    comentario: str = "PRUEBA",
) -> dict:
    return {
        "comentario": comentario,
        "created_at": datetime(2026, 9, 2, 22, 45, 48),
        "destination_msisdn": None,
        "external_transaction_datetime": datetime(
            2026, 9, 2, 17, 45, 48
        ),
        "id": 1303731,
        "id_reversal": None,
        "id_transaction_core_pdp": "TEST_CORE",
        "id_transaction_external": "TEST_EXT",
        "id_transaction_external_wallet": None,
        "id_transaction_pdp": "TEST_PDP",
        "id_transaction_provider": "TEST_PROVIDER",
        "monto": "5.00",
        "origin_msisdn": "51999999999",
        "process_type": "ENVIO_DINERO_QR",
        "session": "TEST_SESSION",
        "tipo_trx": "CASHOUT",
        "trx_flow": "NIUBIZ",
        "updated_at": datetime(
            2026, 9, 2, 17, 45, 48
        ),
        "_operation": operation,
        "_schema_version": 1,
        "_event_timestamp": "2026-09-02T23:00:00.000000Z",
        "_transaction_id": 123456789,
        "_sequence_number": "999999999",
    }


def build_storage() -> IcebergSilverStorage:
    storage = object.__new__(IcebergSilverStorage)

    storage._database = "pdp-analytics-silver-qa"

    catalog = MagicMock()
    iceberg_table = MagicMock()

    catalog.load_table.return_value = iceberg_table

    storage._catalog = catalog

    return storage


def build_iceberg_arrow_table() -> pa.Schema:
    return pa.schema(
        [
            pa.field("comentario", pa.string()),
            pa.field("created_at", pa.timestamp("us")),
            pa.field("destination_msisdn", pa.string()),
            pa.field(
                "external_transaction_datetime",
                pa.timestamp("us"),
            ),
            pa.field("id", pa.int32()),
            pa.field("id_reversal", pa.string()),
            pa.field(
                "id_transaction_core_pdp",
                pa.string(),
            ),
            pa.field(
                "id_transaction_external",
                pa.string(),
            ),
            pa.field(
                "id_transaction_external_wallet",
                pa.string(),
            ),
            pa.field("id_transaction_pdp", pa.string()),
            pa.field(
                "id_transaction_provider",
                pa.string(),
            ),
            pa.field("monto", pa.string()),
            pa.field("origin_msisdn", pa.string()),
            pa.field("process_type", pa.string()),
            pa.field("session", pa.string()),
            pa.field("tipo_trx", pa.string()),
            pa.field("trx_flow", pa.string()),
            pa.field("updated_at", pa.timestamp("us")),
            pa.field("flag_eliminado", pa.string()),
            pa.field("datalake_operation", pa.string()),
            pa.field(
                "datalake_operation_timestamp",
                pa.timestamp("us"),
            ),
            pa.field(
                "datalake_transaction_id",
                pa.string(),
            ),
            pa.field(
                "datalake_sequence_number",
                pa.string(),
            ),
            pa.field(
                "datalake_schema_version",
                pa.string(),
            ),
        ]
    )


def test_insert_upsert_uses_dynamodb_silver_table_name():
    storage = build_storage()

    iceberg_table = storage._catalog.load_table.return_value

    result = MagicMock()
    result.rows_updated = 0
    result.rows_inserted = 1

    iceberg_table.upsert.return_value = result
    iceberg_table.schema.return_value.as_arrow.return_value = (
        build_iceberg_arrow_table()
    )

    storage.upsert_batch(
        records=pa.Table.from_pylist([build_record("insert")]),
        source="mysql",
        schema="app_bim_prod_1",
        table="interop_trx",
        silver_table="payments-interop-trx",
        schema_version=1,
        join_cols=["id"],
    )

    storage._catalog.load_table.assert_called_once_with(
        ("pdp-analytics-silver-qa", "payments-interop-trx")
    )

    iceberg_table.upsert.assert_called_once()

    args, kwargs = iceberg_table.upsert.call_args

    arrow_table = args[0]

    assert kwargs["join_cols"] == ["id"]
    assert kwargs["when_matched_update_all"] is True
    assert kwargs["when_not_matched_insert_all"] is True

    row = arrow_table.to_pylist()[0]

    assert row["id"] == 1303731
    assert row["flag_eliminado"] == "N"
    assert row["datalake_operation"] == "insert"
    assert row["datalake_transaction_id"] == "123456789"
    assert row["datalake_sequence_number"] == "999999999"
    assert row["datalake_schema_version"] == "1"


def test_update_upsert():
    storage = build_storage()

    iceberg_table = storage._catalog.load_table.return_value

    result = MagicMock()
    result.rows_updated = 1
    result.rows_inserted = 0

    iceberg_table.upsert.return_value = result
    iceberg_table.schema.return_value.as_arrow.return_value = (
        build_iceberg_arrow_table()
    )

    storage.upsert_batch(
        records=pa.Table.from_pylist([
            build_record(
                "update",
                comentario="PRUEBA_UPDATE",
            )
        ]),
        source="mysql",
        schema="app_bim_prod_1",
        table="interop_trx",
        silver_table="payments-interop-trx",
        schema_version=1,
        join_cols=["id"],
    )

    iceberg_table.upsert.assert_called_once()

    args, kwargs = iceberg_table.upsert.call_args

    arrow_table = args[0]
    row = arrow_table.to_pylist()[0]

    assert kwargs["join_cols"] == ["id"]

    assert row["id"] == 1303731
    assert row["comentario"] == "PRUEBA_UPDATE"
    assert row["flag_eliminado"] == "N"
    assert row["datalake_operation"] == "update"
    assert row["datalake_transaction_id"] == "123456789"
    assert row["datalake_sequence_number"] == "999999999"


def test_delete_upsert():
    storage = build_storage()

    iceberg_table = storage._catalog.load_table.return_value

    result = MagicMock()
    result.rows_updated = 1
    result.rows_inserted = 0

    iceberg_table.upsert.return_value = result
    iceberg_table.schema.return_value.as_arrow.return_value = (
        build_iceberg_arrow_table()
    )

    storage.upsert_batch(
        records=pa.Table.from_pylist([build_record("delete")]),
        source="mysql",
        schema="app_bim_prod_1",
        table="interop_trx",
        silver_table="payments-interop-trx",
        schema_version=1,
        join_cols=["id"],
    )

    iceberg_table.upsert.assert_called_once()

    args, kwargs = iceberg_table.upsert.call_args

    arrow_table = args[0]
    row = arrow_table.to_pylist()[0]

    assert kwargs["join_cols"] == ["id"]

    assert row["id"] == 1303731

    # DELETE lógico
    assert row["flag_eliminado"] == "S"

    assert row["datalake_operation"] == "delete"
    assert row["datalake_transaction_id"] == "123456789"
    assert row["datalake_sequence_number"] == "999999999"
    assert row["datalake_schema_version"] == "1"


def test_upsert_rejects_empty_silver_table_name():
    storage = build_storage()

    with pytest.raises(ValueError, match="silver_table"):
        storage.upsert_batch(
            records=pa.Table.from_pylist([build_record("insert")]),
            source="mysql",
            schema="app_bim_prod_1",
            table="interop_trx",
            silver_table=" ",
            schema_version=1,
            join_cols=["id"],
        )


def test_unsupported_operation_is_skipped():
    storage = build_storage()

    iceberg_table = storage._catalog.load_table.return_value

    iceberg_table.schema.return_value.as_arrow.return_value = (
        build_iceberg_arrow_table()
    )

    storage.upsert_batch(
        records=pa.Table.from_pylist([build_record("invalid")]),
        source="mysql",
        schema="app_bim_prod_1",
        table="interop_trx",
        silver_table="payments-interop-trx",
        schema_version=1,
        join_cols=["id"],
    )

    iceberg_table.upsert.assert_not_called()
