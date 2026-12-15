from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any


class BronzeReader(ABC):

    @abstractmethod
    def read(
        self,
        bucket: str,
        key: str,
    ) -> list[dict[str, Any]]:
        raise NotImplementedError