from __future__ import annotations

from abc import ABC, abstractmethod

from src.domain.models import TableConfig


class ConfigurationRepository(ABC):

    @abstractmethod
    def get_table_config(
        self,
        source: str,
        schema: str,
        table: str,
    ) -> TableConfig:
        raise NotImplementedError