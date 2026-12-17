from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class BronzeMessage:

    bronze_path: str
    source: str
    schema: str
    table: str
    schema_version: int


@dataclass(frozen=True, slots=True)
class ColumnConfig:
    """
    Configuración de una columna definida en DynamoDB.
    """

    column: str
    data_type: str
    lake_data_type: str
    key: bool
    schema_version: int
    enabled: bool


@dataclass(frozen=True, slots=True)
class TableConfig:
    """
    Contrato de una tabla para procesamiento Bronze-to-Silver.
    """

    source: str
    schema: str
    table: str
    silver_table: str
    schema_version: int
    columns: tuple[ColumnConfig, ...]
