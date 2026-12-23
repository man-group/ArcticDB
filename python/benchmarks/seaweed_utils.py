"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.

Utilities for ASV benchmarks that store data on SeaweedFS.

A single SeaweedFS server (started by build_tooling/start_seaweed.sh) is shared by every
benchmark in the ASV run. The server disables automatic vacuuming, so reclaiming space is
the benchmarks' responsibility: hard-delete a whole bucket (SeaweedFS backs each bucket
with a collection of the same name, and dropping the collection removes its volume files
wholesale, no vacuum needed).

Benchmark classes create their own SeaweedClient and use it to reset whatever cache bucket they
own at the start of setup_cache() (delete + recreate the bucket) so each run starts empty and the
previous run's data is reclaimed.

This module has no notion of any other bucket a benchmark class might use (e.g. a per-measurement
work bucket): creating, naming, and deleting those is entirely the calling class's responsibility.
"""

from concurrent.futures import ThreadPoolExecutor, wait as wait_futures
from typing import Dict, Iterable, List, Optional, Tuple
from urllib.parse import urlsplit

import boto3
import botocore
import requests
from arcticdb_ext.cpp_async import io_thread_count
from botocore.config import Config as BotoConfig

_NOT_FOUND_CODES = ("404", "NoSuchBucket", "NotFound")
_DELETE_OBJECTS_BATCH_SIZE = 1000


class SeaweedClient:
    """Client for the shared benchmark SeaweedFS server.

    The connection options default to the local benchmark server. The sync S3 client and copy
    ThreadPoolExecutor are created lazily on first use and then reused across calls so repeated
    operations share the same connection pool and worker threads.
    """

    def __init__(
        self,
        master_url: str = "http://127.0.0.1:9333",
        s3_endpoint: str = "http://127.0.0.1:8333",
        # The benchmark server runs without an S3 identity file, so any credentials are accepted
        s3_access_key: str = "seaweed",
        s3_secret_key: str = "seaweed",
        # (connect, read): connection failures surface quickly, but dropping collections with many
        # volumes can take a while
        http_timeout=(5, 600),
    ):
        self.master_url = master_url
        self.s3_endpoint = s3_endpoint
        self.s3_access_key = s3_access_key
        self.s3_secret_key = s3_secret_key
        self.http_timeout = http_timeout

        # The sync client and executor start uninitialised and are created on first use
        self.sync_client = None
        self._sync_pool_size = 64
        self._executor: Optional[ThreadPoolExecutor] = None
        self._executor_max_workers: Optional[int] = None
        # Cached list_objects_v2 keys for explicitly immutable (source_bucket, prefix) pairs
        self._prefix_keys_cache: Dict[Tuple[str, str], List[str]] = {}

    def _get_sync_client(self, min_pool_connections: int = 64):
        """Sync S3 client for the benchmark server; created once and reused so repeated calls
        share the same client and connection pool instead of reconnecting every time."""
        pool_size = max(64, min_pool_connections)
        if self.sync_client is None or self._sync_pool_size < pool_size:
            self.sync_client = boto3.client(
                "s3",
                endpoint_url=self.s3_endpoint,
                aws_access_key_id=self.s3_access_key,
                aws_secret_access_key=self.s3_secret_key,
                region_name="us-east-1",
                config=BotoConfig(s3={"addressing_style": "path"}, max_pool_connections=pool_size),
            )
            self._sync_pool_size = pool_size
        return self.sync_client

    def _get_executor(self, max_concurrency: int) -> ThreadPoolExecutor:
        if self._executor is None or self._executor_max_workers != max_concurrency:
            if self._executor is not None:
                self._executor.shutdown(wait=True)
            self._executor = ThreadPoolExecutor(max_workers=max_concurrency)
            self._executor_max_workers = max_concurrency
        return self._executor

    def _invalidate_prefix_cache(self, bucket: str) -> None:
        stale = [key for key in self._prefix_keys_cache if key[0] == bucket]
        for key in stale:
            del self._prefix_keys_cache[key]

    def close(self) -> None:
        if self._executor is not None:
            self._executor.shutdown(wait=True)
            self._executor = None
            self._executor_max_workers = None

    def arctic_uri(self, bucket: str, path_prefix: Optional[str] = None) -> str:
        """Arctic connection string for a bucket on the benchmark SeaweedFS server, optionally scoped
        to a path_prefix within the bucket."""
        parsed = urlsplit(self.s3_endpoint)
        scheme = "s3s" if parsed.scheme == "https" else "s3"
        uri = f"{scheme}://{parsed.hostname}:{bucket}?access={self.s3_access_key}&secret={self.s3_secret_key}"
        if parsed.port:
            uri += f"&port={parsed.port}"
        if path_prefix is not None:
            uri += f"&path_prefix={path_prefix}"
        return uri

    def grow_bucket_volumes(self, bucket: str, count: Optional[int] = None) -> None:
        """
        Pre-create `count` volumes (default: ArcticDB's actual IO thread count) in the bucket's collection.

        Volumes serialise appends, so a bucket needs at least as many volumes as ArcticDB has IO
        threads for concurrent writes not to contend on volume-level locks. /vol/grow is additive,
        so only call this on a freshly created bucket.
        """
        count = count if count is not None else io_thread_count()
        response = requests.get(
            f"{self.master_url}/vol/grow", params={"collection": bucket, "count": count}, timeout=self.http_timeout
        )
        try:
            body = response.json() if response.content else {}
        except ValueError:
            body = {}
        error = body.get("error") if isinstance(body, dict) else None
        if error:
            raise RuntimeError(f"SeaweedFS master /vol/grow failed: {error}")
        response.raise_for_status()

    @staticmethod
    def _is_not_found(exc: botocore.exceptions.ClientError) -> bool:
        return exc.response["Error"]["Code"] in _NOT_FOUND_CODES

    def bucket_exists(self, bucket: str) -> bool:
        try:
            self._get_sync_client().head_bucket(Bucket=bucket)
            return True
        except botocore.exceptions.ClientError as e:
            if self._is_not_found(e):
                return False
            raise

    def create_bucket(self, bucket: str, volume_count: Optional[int] = None) -> None:
        """Create the bucket and pre-grow its volumes (see grow_bucket_volumes)."""
        self._invalidate_prefix_cache(bucket)
        self._get_sync_client().create_bucket(Bucket=bucket)
        self.grow_bucket_volumes(bucket, volume_count)

    def ensure_bucket(self, bucket: str, volume_count: Optional[int] = None) -> bool:
        """Ensure `bucket` exists and return True if it was created (and grown)."""
        if self.bucket_exists(bucket):
            return False
        self.create_bucket(bucket, volume_count=volume_count)
        return True

    def delete_bucket(self, bucket: str) -> None:
        self._invalidate_prefix_cache(bucket)
        try:
            self._get_sync_client().delete_bucket(Bucket=bucket)
        except botocore.exceptions.ClientError as e:
            if self._is_not_found(e):
                return
            raise

    def clear_bucket(self, bucket: str, prefix: str = "") -> int:
        """Delete all objects in `bucket` (optionally under `prefix`) in batches of 1,000.

        Keeps the bucket alive without calling /vol/grow, and never uses cached key listings.
        Returns the number of deleted objects (0 if the bucket is missing or already empty).
        """
        self._invalidate_prefix_cache(bucket)
        client = self._get_sync_client()
        try:
            keys = self._list_prefix(client, bucket, prefix)
        except botocore.exceptions.ClientError as e:
            if self._is_not_found(e):
                return 0
            raise
        if not keys:
            return 0
        deleted = 0
        for i in range(0, len(keys), _DELETE_OBJECTS_BATCH_SIZE):
            chunk = keys[i : i + _DELETE_OBJECTS_BATCH_SIZE]
            resp = client.delete_objects(
                Bucket=bucket,
                Delete={"Objects": [{"Key": key} for key in chunk], "Quiet": True},
            )
            errors = resp.get("Errors") if isinstance(resp, dict) else None
            if errors:
                raise RuntimeError(f"Failed to delete objects from bucket {bucket!r}: {errors}")
            deleted += len(chunk)
        return deleted

    @staticmethod
    def _list_prefix(client, bucket: str, prefix: str) -> List[str]:
        keys: List[str] = []
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
            keys.extend(obj["Key"] for obj in page.get("Contents", []))
        return keys

    def _list_prefix_cached(self, client, bucket: str, prefix: str, use_cache: bool) -> List[str]:
        if not use_cache:
            return self._list_prefix(client, bucket, prefix)
        cache_key = (bucket, prefix)
        cached = self._prefix_keys_cache.get(cache_key)
        if cached is not None:
            return cached
        keys = self._list_prefix(client, bucket, prefix)
        self._prefix_keys_cache[cache_key] = keys
        return keys

    def _list_unique_keys(self, client, source: str, prefixes: Optional[Iterable[str]], use_cache: bool) -> List[str]:
        prefix_list = list(prefixes) if prefixes is not None else [""]
        # Deduplicated so overlapping prefixes cannot copy the same key twice
        return list(
            dict.fromkeys(
                key for prefix in prefix_list for key in self._list_prefix_cached(client, source, prefix, use_cache)
            )
        )

    def copy_bucket(
        self,
        source: str,
        destination: str,
        prefixes: Optional[Iterable[str]] = None,
        max_concurrency: int = 64,
        cache_source_listing: bool = False,
    ) -> int:
        """
        Server-side copy of `source` into the existing bucket `destination`, optionally restricted
        to the given key prefixes. Returns the number of objects copied.

        Uses a reusable ThreadPoolExecutor over the shared synchronous boto3 S3 client (which is
        thread-safe for operations once created, with its urllib3 connection pool sized to at least
        `max_concurrency`). Set `cache_source_listing=True` only for immutable source buckets.
        """
        client = self._get_sync_client(min_pool_connections=max_concurrency)
        keys = self._list_unique_keys(client, source, prefixes, cache_source_listing)
        if not keys:
            return 0

        def _copy_one(key: str) -> None:
            client.copy_object(Bucket=destination, Key=key, CopySource={"Bucket": source, "Key": key})

        executor = self._get_executor(max_concurrency)
        futures = [executor.submit(_copy_one, key) for key in keys]
        try:
            for future in futures:
                future.result()
        except BaseException:
            for future in futures:
                future.cancel()
            wait_futures(futures)
            raise
        return len(keys)
