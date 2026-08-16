"""MinIO/S3 object inspection without downloading large objects."""

from __future__ import annotations

from dataclasses import dataclass

from ai.config.ai_settings import get_ai_settings


@dataclass
class ObjectPrefixSummary:
    bucket: str
    prefix: str
    object_count: int
    total_size_bytes: int


class MinioObjectTool:
    def build_client(self):
        settings = get_ai_settings()
        import boto3
        from botocore.config import Config

        return boto3.client(
            "s3",
            endpoint_url=settings.minio_endpoint,
            aws_access_key_id=settings.minio_access_key,
            aws_secret_access_key=settings.minio_secret_key,
            region_name="ap-south-1",
            config=Config(connect_timeout=2, read_timeout=2, retries={"max_attempts": 1}),
        )

    def summarize_prefix(self, bucket: str, prefix: str, s3_client=None) -> ObjectPrefixSummary:
        client = s3_client or self.build_client()
        count = 0
        size = 0
        paginator = client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                count += 1
                size += int(obj.get("Size", 0))
        return ObjectPrefixSummary(bucket=bucket, prefix=prefix, object_count=count, total_size_bytes=size)
