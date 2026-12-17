from __future__ import annotations

from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from src.infrastructure.logger import logger
from src.ports.bronze_reader import BronzeReader


class S3BronzeReader(BronzeReader):

    def __init__(
        self,
        s3_client: Any,
    ) -> None:

        self._s3 = s3_client

    def read(
        self,
        bucket: str,
        key: str,
    ) -> list[dict[str, Any]]:

        logger.info(
            "Reading Bronze Parquet: "
            "bucket=%s key=%s",
            bucket,
            key,
        )

        response = self._s3.get_object(
            Bucket=bucket,
            Key=key,
        )

        body = response["Body"].read()

        table = pq.read_table(
            pa.BufferReader(body)
        )

        records = table.to_pylist()

        logger.info(
            "Bronze Parquet read successfully: "
            "bucket=%s key=%s records=%s",
            bucket,
            key,
            len(records),
        )

        return records