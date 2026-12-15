import io
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pyarrow.parquet as pq

from src.adapters.s3.bronze_reader import S3BronzeReader


def test_read_bronze_parquet():
    records = [
        {
            "id": 1303731,
            "comentario": "PRUEBA",
            "_operation": "insert",
        },
        {
            "id": 1303732,
            "comentario": "PRUEBA_2",
            "_operation": "update",
        },
    ]

    table = pa.Table.from_pylist(records)

    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    buffer.seek(0)

    s3_client = MagicMock()

    s3_client.get_object.return_value = {
        "Body": MagicMock(
            read=MagicMock(
                return_value=buffer.getvalue()
            )
        )
    }

    reader = S3BronzeReader(
        s3_client=s3_client,
    )

    result = reader.read(
        bucket="qa-lakehouse-bronze-zone-992382450203",
        key=(
            "source=mysql/"
            "schema=app_bim_prod_1/"
            "table=interop_trx/"
            "year=2026/month=09/day=02/"
            "batch-test.parquet"
        ),
    )

    s3_client.get_object.assert_called_once_with(
        Bucket="qa-lakehouse-bronze-zone-992382450203",
        Key=(
            "source=mysql/"
            "schema=app_bim_prod_1/"
            "table=interop_trx/"
            "year=2026/month=09/day=02/"
            "batch-test.parquet"
        ),
    )

    assert result == records
    assert len(result) == 2
    assert result[0]["id"] == 1303731
    assert result[0]["_operation"] == "insert"
    assert result[1]["id"] == 1303732
    assert result[1]["_operation"] == "update"


def test_read_empty_bronze_parquet():
    table = pa.table(
        {
            "id": pa.array([], type=pa.int32()),
            "comentario": pa.array([], type=pa.string()),
        }
    )

    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    buffer.seek(0)

    s3_client = MagicMock()

    s3_client.get_object.return_value = {
        "Body": MagicMock(
            read=MagicMock(
                return_value=buffer.getvalue()
            )
        )
    }

    reader = S3BronzeReader(
        s3_client=s3_client,
    )

    result = reader.read(
        bucket="qa-lakehouse-bronze-zone-992382450203",
        key="batch-empty.parquet",
    )

    s3_client.get_object.assert_called_once_with(
        Bucket="qa-lakehouse-bronze-zone-992382450203",
        Key="batch-empty.parquet",
    )

    assert result == []