"""S3-compatible object store adapter (MinIO locally, S3 in AWS mode)."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Protocol

import boto3
from botocore.client import BaseClient
from botocore.exceptions import ClientError
from botocore.config import Config

from ingestion.bronze_writer.batch import sha256_hex

logger = logging.getLogger(__name__)


class ObjectStore(Protocol):
    def ensure_bucket(self) -> None: ...

    def put_bytes_immutable(self, key: str, body: bytes, content_type: str) -> None: ...

    def put_json(self, key: str, body: bytes) -> None: ...

    def put_mutable(self, key: str, body: bytes, content_type: str) -> None: ...

    def get_bytes(self, key: str) -> bytes: ...

    def exists(self, key: str) -> bool: ...

    def list_keys(self, prefix: str) -> list[str]: ...


@dataclass
class S3ObjectStore:
    client: BaseClient
    bucket: str

    @classmethod
    def from_settings(
        cls,
        *,
        endpoint_url: str | None,
        region: str,
        access_key: str,
        secret_key: str,
        bucket: str,
    ) -> S3ObjectStore:
        # Path-style addressing is required for most MinIO deployments.
        # Build an explicit Session so a placeholder AWS_PROFILE in .env cannot
        # break local MinIO access.
        config = Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 5, "mode": "standard"},
        )
        session = boto3.session.Session(
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=region,
        )
        client = session.client(
            "s3",
            endpoint_url=endpoint_url,
            config=config,
        )
        return cls(client=client, bucket=bucket)

    def ensure_bucket(self) -> None:
        try:
            self.client.head_bucket(Bucket=self.bucket)
            return
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code not in {"404", "NoSuchBucket", "NotFound", "403"}:
                # 403 can mean bucket missing on some MinIO setups; try create.
                if code not in {"403", "AccessDenied"}:
                    raise
        try:
            self.client.create_bucket(Bucket=self.bucket)
            logger.info("created_bucket bucket=%s", self.bucket)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code not in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                raise

    def put_bytes_immutable(self, key: str, body: bytes, content_type: str) -> None:
        """Write once. Matching existing bytes are OK; conflicting bytes fail."""
        if self.exists(key):
            existing = self.get_bytes(key)
            if existing == body:
                logger.info("object_already_durable key=%s bytes=%s", key, len(body))
                return
            raise RuntimeError(
                f"immutable object conflict key={key}: "
                f"existing_sha256={sha256_hex(existing)} "
                f"new_sha256={sha256_hex(body)}"
            )
        self.client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=body,
            ContentType=content_type,
            ContentLength=len(body),
        )
        stored = self.get_bytes(key)
        if stored != body:
            raise RuntimeError(f"post-write checksum mismatch for key={key}")

    def put_json(self, key: str, body: bytes) -> None:
        self.put_bytes_immutable(key, body, content_type="application/json")

    def put_mutable(self, key: str, body: bytes, content_type: str) -> None:
        """Overwrite-friendly put for control/state objects (not Bronze data)."""
        self.client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=body,
            ContentType=content_type,
            ContentLength=len(body),
        )

    def get_bytes(self, key: str) -> bytes:
        resp = self.client.get_object(Bucket=self.bucket, Key=key)
        return resp["Body"].read()

    def exists(self, key: str) -> bool:
        try:
            self.client.head_object(Bucket=self.bucket, Key=key)
            return True
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in {"404", "NoSuchKey", "NotFound"}:
                return False
            raise

    def list_keys(self, prefix: str) -> list[str]:
        keys: list[str] = []
        token: str | None = None
        while True:
            kwargs: dict = {"Bucket": self.bucket, "Prefix": prefix}
            if token:
                kwargs["ContinuationToken"] = token
            resp = self.client.list_objects_v2(**kwargs)
            for item in resp.get("Contents", []) or []:
                keys.append(item["Key"])
            if not resp.get("IsTruncated"):
                break
            token = resp.get("NextContinuationToken")
        return keys


class InMemoryObjectStore:
    """Test double with optional failure-injection hooks."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.fail_before_put_key: str | None = None
        self.calls: list[tuple[str, str]] = []

    def ensure_bucket(self) -> None:
        return

    def put_bytes_immutable(self, key: str, body: bytes, content_type: str) -> None:
        self.calls.append(("put", key))
        if self.fail_before_put_key and key.endswith(self.fail_before_put_key):
            raise RuntimeError(f"injected failure before put key={key}")
        if key in self.objects and self.objects[key] != body:
            raise RuntimeError(f"immutable object conflict key={key}")
        self.objects[key] = body

    def put_json(self, key: str, body: bytes) -> None:
        self.put_bytes_immutable(key, body, content_type="application/json")

    def put_mutable(self, key: str, body: bytes, content_type: str) -> None:
        self.calls.append(("put_mutable", key))
        self.objects[key] = body

    def get_bytes(self, key: str) -> bytes:
        return self.objects[key]

    def exists(self, key: str) -> bool:
        return key in self.objects

    def list_keys(self, prefix: str) -> list[str]:
        return sorted(k for k in self.objects if k.startswith(prefix))
