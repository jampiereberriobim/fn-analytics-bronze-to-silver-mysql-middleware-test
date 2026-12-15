import json
from unittest.mock import MagicMock, patch

from src.handler import lambda_handler


def build_message(
    message_id: str,
    bronze_path: str,
) -> dict:
    return {
        "messageId": message_id,
        "body": json.dumps(
            {
                "bronze_path": bronze_path,
                "source": "mysql",
                "schema": "app_bim_prod_1",
                "table": "interop_trx",
                "schema_version": 1,
            }
        ),
    }


def test_handler_processes_all_sqs_messages_successfully():
    processor = MagicMock()

    event = {
        "Records": [
            build_message(
                "message-1",
                "s3://bucket/file-1.parquet",
            ),
            build_message(
                "message-2",
                "s3://bucket/file-2.parquet",
            ),
        ]
    }

    with patch(
        "src.handler._processor",
        processor,
    ):
        result = lambda_handler(event, None)

    assert result == {
        "batchItemFailures": []
    }

    assert processor.execute.call_count == 2


def test_handler_returns_failed_message():
    processor = MagicMock()

    processor.execute.side_effect = [
        None,
        Exception("Error processing Bronze"),
    ]

    event = {
        "Records": [
            build_message(
                "message-1",
                "s3://bucket/file-1.parquet",
            ),
            build_message(
                "message-2",
                "s3://bucket/file-2.parquet",
            ),
        ]
    }

    with patch(
        "src.handler._processor",
        processor,
    ):
        result = lambda_handler(event, None)

    assert result == {
        "batchItemFailures": [
            {
                "itemIdentifier": "message-2"
            }
        ]
    }

    assert processor.execute.call_count == 2


def test_handler_returns_all_failed_messages():
    processor = MagicMock()

    processor.execute.side_effect = Exception(
        "Error processing Bronze"
    )

    event = {
        "Records": [
            build_message(
                "message-1",
                "s3://bucket/file-1.parquet",
            ),
            build_message(
                "message-2",
                "s3://bucket/file-2.parquet",
            ),
        ]
    }

    with patch(
        "src.handler._processor",
        processor,
    ):
        result = lambda_handler(event, None)

    assert result == {
        "batchItemFailures": [
            {
                "itemIdentifier": "message-1"
            },
            {
                "itemIdentifier": "message-2"
            },
        ]
    }

    assert processor.execute.call_count == 2


def test_handler_empty_event():
    processor = MagicMock()

    event = {
        "Records": []
    }

    with patch(
        "src.handler._processor",
        processor,
    ):
        result = lambda_handler(event, None)

    assert result == {
        "batchItemFailures": []
    }

    processor.execute.assert_not_called()


def test_handler_empty_message_body():
    processor = MagicMock()

    event = {
        "Records": [
            {
                "messageId": "message-1",
                "body": "",
            }
        ]
    }

    with patch(
        "src.handler._processor",
        processor,
    ):
        result = lambda_handler(event, None)

    assert result == {
        "batchItemFailures": [
            {
                "itemIdentifier": "message-1"
            }
        ]
    }

    processor.execute.assert_not_called()