from __future__ import annotations

from abc import ABC, abstractmethod
import pyarrow as pa


class BronzeReader(ABC):

    @abstractmethod
    def read(
        self,
        bucket: str,
        key: str,
    ) -> pa.Table:
        raise NotImplementedError