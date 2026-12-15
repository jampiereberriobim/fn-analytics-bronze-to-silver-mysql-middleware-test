from __future__ import annotations

from typing import Any

import boto3


def get_s3_client() -> Any:
    return boto3.client(
        "s3"
    )


def get_dynamodb_resource() -> Any:
    return boto3.resource(
        "dynamodb"
    )