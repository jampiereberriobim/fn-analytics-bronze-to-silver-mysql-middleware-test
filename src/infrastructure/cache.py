from __future__ import annotations

import time
from dataclasses import dataclass
from threading import Lock

from src.domain.models import TableConfig


DEFAULT_CACHE_TTL_SECONDS = 15 * 60


@dataclass(frozen=True, slots=True)
class _CacheEntry:
    config: TableConfig
    loaded_at: float


class TableConfigCache:
    """
    Cache en memoria del execution environment de Lambda.

    La configuración se mantiene mientras el execution environment
    permanezca caliente.

    Cada configuración tiene un TTL configurable.
    Cuando el TTL expira, get() devuelve None para provocar
    una nueva consulta a DynamoDB.
    """

    def __init__(
        self,
        ttl_seconds: int = DEFAULT_CACHE_TTL_SECONDS,
    ) -> None:

        if ttl_seconds <= 0:
            raise ValueError(
                "Cache TTL must be greater than zero"
            )

        self._ttl_seconds = ttl_seconds

        self._cache: dict[
            tuple[str, str, str],
            _CacheEntry,
        ] = {}

        self._lock = Lock()

    def get(
        self,
        source: str,
        schema: str,
        table: str,
    ) -> TableConfig | None:

        key = (
            source,
            schema,
            table,
        )

        now = time.monotonic()

        with self._lock:

            entry = self._cache.get(key)

            if entry is None:
                return None

            age = now - entry.loaded_at

            if age >= self._ttl_seconds:

                self._cache.pop(
                    key,
                    None,
                )

                return None

            return entry.config

    def put(
        self,
        config: TableConfig,
    ) -> None:

        key = (
            config.source,
            config.schema,
            config.table,
        )

        entry = _CacheEntry(
            config=config,
            loaded_at=time.monotonic(),
        )

        with self._lock:

            self._cache[key] = entry

    def invalidate(
        self,
        source: str,
        schema: str,
        table: str,
    ) -> None:

        key = (
            source,
            schema,
            table,
        )

        with self._lock:

            self._cache.pop(
                key,
                None,
            )

    def clear(self) -> None:

        with self._lock:

            self._cache.clear()