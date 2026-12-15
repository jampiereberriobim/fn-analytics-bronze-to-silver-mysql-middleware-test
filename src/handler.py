from __future__ import annotations

import json
from typing import Any

from src.application.process_bronze_batch import (
    ProcessBronzeBatch,
)
from src.domain.models import BronzeMessage
from src.infrastructure.container import (
    build_processor,
)
from src.infrastructure.logger import logger


_processor: ProcessBronzeBatch = build_processor()


def lambda_handler(
    event: dict[str, Any],
    context: object,
) -> dict[str, list[dict[str, str]]]:

    del context

    records = event.get(
        "Records",
        [],
    )

    logger.info(
        "SQS batch received: records=%s",
        len(records),
    )

    if not records:

        return {
            "batchItemFailures": []
        }

    batch_item_failures: list[
        dict[str, str]
    ] = []

    for record in records:

        message_id = str(
            record.get(
                "messageId",
                "unknown",
            )
        )

        try:

            body = record.get(
                "body"
            )

            if not body:
                raise ValueError(
                    "SQS message body is empty"
                )

            payload = json.loads(
                body
            )

            message = BronzeMessage(
                bronze_path=str(
                    payload["bronze_path"]
                ),
                source=str(
                    payload["source"]
                ),
                schema=str(
                    payload["schema"]
                ),
                table=str(
                    payload["table"]
                ),
                schema_version=int(
                    payload[
                        "schema_version"
                    ]
                ),
            )

            logger.info(
                "Processing SQS message: "
                "message_id=%s "
                "schema=%s table=%s "
                "bronze_path=%s",
                message_id,
                message.schema,
                message.table,
                message.bronze_path,
            )

            _processor.execute(
                message
            )

            logger.info(
                "SQS message processed successfully: "
                "message_id=%s",
                message_id,
            )

        except Exception as exc:

            logger.exception(
                "Technical error processing SQS "
                "message: message_id=%s error=%s",
                message_id,
                exc,
            )

            batch_item_failures.append(
                {
                    "itemIdentifier": (
                        message_id
                    )
                }
            )

    logger.info(
        "SQS batch processing completed: "
        "records=%s failures=%s",
        len(records),
        len(batch_item_failures),
    )

    return {
        "batchItemFailures": (
            batch_item_failures
        )
    }