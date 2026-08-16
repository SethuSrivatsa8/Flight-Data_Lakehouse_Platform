"""Bronze completion sentinel inspection."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass
class BronzeCompletionStatus:
    prefix: str
    complete: bool
    object_count: int
    recommendation: str


class BronzeCompletionTool:
    def check_local_prefix(self, prefix: str | Path) -> BronzeCompletionStatus:
        path = Path(prefix)
        objects = [p for p in path.rglob("*") if p.is_file()] if path.exists() else []
        complete = any(p.name == "_COMPLETE" for p in objects)
        recommendation = (
            "Partition is complete and safe for Silver."
            if complete
            else "Missing _COMPLETE sentinel. Treat as partial and rerun Bronze for this logical partition."
        )
        return BronzeCompletionStatus(str(path), complete, len(objects), recommendation)

    def check_local_date_partition(self, root: str | Path, base_prefix: str, partition_date: str) -> BronzeCompletionStatus:
        path = Path(root) / base_prefix
        if not path.exists():
            return BronzeCompletionStatus(
                str(path / f"**/dt={partition_date}"),
                False,
                0,
                "Local Bronze prefix not found. Cannot prove this partition is complete from local files.",
            )
        objects = [
            p for p in path.rglob("*")
            if p.is_file() and f"dt={partition_date}" in {part for part in p.parts}
        ]
        complete = any(p.name == "_COMPLETE" for p in objects)
        recommendation = (
            "At least one local _COMPLETE sentinel was found for this source/date."
            if complete
            else "No local _COMPLETE sentinel found for this source/date. Treat as missing or verify MinIO."
        )
        return BronzeCompletionStatus(str(path / f"**/dt={partition_date}"), complete, len(objects), recommendation)

    def check_s3_prefix(self, s3_client, bucket: str, prefix: str) -> BronzeCompletionStatus:
        sentinel = f"{prefix.rstrip('/')}/_COMPLETE"
        complete = False
        object_count = 0
        try:
            paginator = s3_client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
                object_count += len(page.get("Contents", []))
                complete = complete or any(obj.get("Key") == sentinel for obj in page.get("Contents", []))
        except Exception:
            pass
        recommendation = (
            "Partition is complete and safe for Silver."
            if complete
            else "Missing _COMPLETE sentinel. Rerun Bronze before Silver reads this prefix."
        )
        return BronzeCompletionStatus(prefix, complete, object_count, recommendation)

    def check_s3_date_partition(self, s3_client, bucket: str, base_prefix: str, partition_date: str) -> BronzeCompletionStatus:
        base = base_prefix.strip("/")
        date_token = f"dt={partition_date}"
        complete = False
        object_count = 0
        try:
            paginator = s3_client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=bucket, Prefix=base):
                for obj in page.get("Contents", []):
                    key = obj.get("Key", "")
                    if f"/{date_token}/" in key or key.startswith(f"{base}/{date_token}/"):
                        object_count += 1
                        complete = complete or key.endswith("/_COMPLETE")
        except Exception:
            return BronzeCompletionStatus(
                f"s3://{bucket}/{base}/**/{date_token}",
                False,
                0,
                "Could not inspect MinIO/S3 for this source/date. Verify service availability.",
            )
        recommendation = (
            "At least one MinIO _COMPLETE sentinel was found for this source/date."
            if complete
            else "No MinIO _COMPLETE sentinel found for this source/date. Rerun Bronze or verify the source-specific prefix."
        )
        return BronzeCompletionStatus(f"s3://{bucket}/{base}/**/{date_token}", complete, object_count, recommendation)
