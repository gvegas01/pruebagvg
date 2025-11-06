#!/usr/bin/env python3
"""PySpark job to delete S3 objects listed in a manifest file.

The manifest file can contain either fully-qualified S3 URIs (one per line)
or object keys relative to a `--default-bucket`. Lines starting with `#` and
blank lines are ignored. Deletions are batched per bucket (max 1000 objects
per call) to minimise S3 API requests.

Example usage (submit as EMR step):

    spark-submit \
        s3://my-code-bucket/jobs/delete_s3_objects.py \
        --objects-file s3://my-data-bucket/manifests/to-delete.txt \
        --default-bucket my-data-bucket

"""

from __future__ import annotations

import argparse
import logging
from collections import defaultdict
from typing import Dict, Iterable, Iterator, List, Optional, Tuple
from urllib.parse import urlparse

import boto3
from botocore.exceptions import BotoCoreError, ClientError
from pyspark.sql import SparkSession


LOGGER = logging.getLogger(__name__)


def _configure_logging(verbose: bool) -> None:
    level = logging.INFO if verbose else logging.WARNING
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Delete S3 objects via PySpark")
    parser.add_argument(
        "--objects-file",
        required=True,
        help="S3 URI pointing to the manifest file with the objects to delete.",
    )
    parser.add_argument(
        "--default-bucket",
        help=(
            "Bucket name to use for manifest entries that only provide the object key. "
            "Required if any manifest line is not a full s3:// URI."
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="List the objects that would be deleted without making API calls.",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Increase logging verbosity on the driver.",
    )
    return parser.parse_args()


def parse_manifest_line(line: str, default_bucket: Optional[str]) -> Optional[Tuple[str, str]]:
    """Parse a manifest entry into (bucket, key).

    Returns None for blank/comment lines.
    Raises ValueError if the line cannot be interpreted.
    """

    stripped = line.strip()
    if not stripped or stripped.startswith("#"):
        return None

    if stripped.startswith("s3://"):
        parsed = urlparse(stripped)
        bucket = parsed.netloc
        key = parsed.path.lstrip("/")
        if not bucket or not key:
            raise ValueError(f"Entrada S3 inválida: {line!r}")
        return bucket, key

    if not default_bucket:
        raise ValueError(
            "Se encontró una línea sin bucket explícito y no se proporcionó "
            "--default-bucket."
        )

    return default_bucket, stripped


def delete_partition(
    iterator: Iterable[str],
    default_bucket: Optional[str],
    dry_run: bool,
) -> Iterator[Tuple[int, int, int]]:
    """Delete objects for a single RDD partition.

    Yields a tuple: (deleted_count, failed_count, skipped_count)
    """

    session = boto3.session.Session()
    s3_client = session.client("s3")

    buffers: Dict[str, List[Dict[str, str]]] = defaultdict(list)
    deleted = failed = skipped = 0

    def flush(bucket: str) -> None:
        nonlocal deleted, failed
        batch = buffers[bucket]
        if not batch:
            return
        if dry_run:
            deleted += len(batch)
            buffers[bucket] = []
            return
        try:
            response = s3_client.delete_objects(
                Bucket=bucket,
                Delete={"Objects": batch},
            )
        except (ClientError, BotoCoreError):
            failed += len(batch)
        else:
            deleted += len(response.get("Deleted", []))
            failed += len(response.get("Errors", []))
        finally:
            buffers[bucket] = []

    for raw_line in iterator:
        try:
            parsed = parse_manifest_line(raw_line, default_bucket)
        except ValueError:
            skipped += 1
            continue

        if parsed is None:
            skipped += 1
            continue

        bucket, key = parsed
        buffers[bucket].append({"Key": key})

        if len(buffers[bucket]) >= 1000:
            flush(bucket)

    for bucket in list(buffers):
        flush(bucket)

    yield deleted, failed, skipped


def main() -> None:
    args = parse_args()
    _configure_logging(args.verbose)

    spark = SparkSession.builder.appName("delete-s3-objects").getOrCreate()
    sc = spark.sparkContext

    logger = sc._jvm.org.apache.log4j.LogManager.getLogger("DeleteS3Objects")
    logger.info("Leyendo manifiesto desde %s", args.objects_file)

    default_bucket_bc = sc.broadcast(args.default_bucket)

    stats_rdd = (
        sc.textFile(args.objects_file)
        .mapPartitions(
            lambda rows: delete_partition(rows, default_bucket_bc.value, args.dry_run)
        )
    )

    if stats_rdd.isEmpty():
        LOGGER.warning("El manifiesto no contiene entradas válidas. Nada que eliminar.")
        return

    deleted_total, failed_total, skipped_total = stats_rdd.reduce(
        lambda a, b: (a[0] + b[0], a[1] + b[1], a[2] + b[2])
    )

    message = (
        f"Objetos eliminados: {deleted_total}; fallidos: {failed_total}; "
        f"omitidos/comentarios: {skipped_total}"
    )
    if failed_total:
        LOGGER.error(message)
        raise SystemExit(1)

    LOGGER.info(message)


if __name__ == "__main__":
    main()

