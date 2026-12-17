from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any


class SilverStorage(ABC):

    @abstractmethod
    def upsert_batch(
        self,
        records: list[dict[str, Any]],
        source: str,
        schema: str,
        table: str,
        silver_table: str,
        schema_version: int,
        join_cols: list[str],
    ) -> None:
        raise NotImplementedError
