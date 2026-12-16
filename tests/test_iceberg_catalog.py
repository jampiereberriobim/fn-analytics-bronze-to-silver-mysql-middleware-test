from __future__ import annotations

import boto3

from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import (
    IntegerType,
    NestedField,
    StringType,
    TimestampType,
)


def test_create_iceberg_table() -> None:

    session = boto3.Session(
        profile_name="PDP-TEST-QA",
        region_name="us-east-1",
    )

    credentials = session.get_credentials()

    assert credentials is not None

    catalog = load_catalog(
        "glue",
        type="glue",
        region="us-east-1",
        **{
            "s3.access-key-id": credentials.access_key,
            "s3.secret-access-key": credentials.secret_key,
            "s3.session-token": credentials.token,
            "s3.region": "us-east-1",
        },
    )

    namespace = (
        "pdp-analytics-silver-qa",
    )

    table_name = (
        "test_iceberg",
    )

    identifier = (
        namespace[0],
        table_name[0],
    )

    # ----------------------------------------------
    # Eliminar tabla anterior si existe
    # ----------------------------------------------

    try:

        catalog.drop_table(
            identifier
        )

    except Exception:

        pass

    # ----------------------------------------------
    # Definir esquema Iceberg
    # ----------------------------------------------

    schema = Schema(
        NestedField(
            field_id=1,
            name="id",
            field_type=IntegerType(),
            required=True,
        ),
        NestedField(
            field_id=2,
            name="nombre",
            field_type=StringType(),
            required=False,
        ),
        NestedField(
            field_id=3,
            name="flag_eliminado",
            field_type=StringType(),
            required=True,
        ),
        NestedField(
            field_id=4,
            name="datalake_operation",
            field_type=StringType(),
            required=True,
        ),
        NestedField(
            field_id=5,
            name="datalake_operation_timestamp",
            field_type=TimestampType(),
            required=True,
        ),
    )

    # ----------------------------------------------
    # Crear tabla
    # ----------------------------------------------

    table = catalog.create_table(
        identifier=identifier,
        schema=schema,
        location=(
            "s3://qa-lakehouse-silver-zone-992382450203/"
            "test_iceberg/"
        ),
    )

    assert table is not None

    # ----------------------------------------------
    # Validar existencia
    # ----------------------------------------------

    assert catalog.table_exists(
        identifier
    )

    # ----------------------------------------------
    # Validar esquema
    # ----------------------------------------------

    loaded_table = catalog.load_table(
        identifier
    )

    loaded_schema = (
        loaded_table.schema()
    )

    field_names = {
        field.name
        for field in loaded_schema.fields
    }

    assert "id" in field_names
    assert "nombre" in field_names
    assert "flag_eliminado" in field_names
    assert (
        "datalake_operation"
        in field_names
    )
    assert (
        "datalake_operation_timestamp"
        in field_names
    )
