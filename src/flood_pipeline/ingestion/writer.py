"""Writes pages of raw records to Parquet, one partition per extraction window."""

from __future__ import annotations

import shutil
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq


@dataclass(frozen=True)
class WriteResult:
    rows: int
    files: int
    partition: Path | None


def write_partition(
    pages: Iterable[list[dict[str, Any]]],
    partition: Path,
    source: str,
    ingested_at: datetime,
) -> WriteResult:
    """Write all pages into `partition`, replacing it if it already exists.

    Idempotent: re-running the same extraction window produces the same
    partition instead of duplicating data. Files are written to a temporary
    directory and swapped in at the end, so a failed run never leaves a
    half-written partition behind.
    """
    tmp = partition.with_name(partition.name + ".inprogress")
    if tmp.exists():
        shutil.rmtree(tmp)
    tmp.mkdir(parents=True)

    rows = files = 0
    ingested_at_iso = ingested_at.isoformat()
    try:
        for records in pages:
            table = pa.Table.from_pylist(records)
            # Lineage columns: where and when each raw row came from.
            table = table.append_column("_source", pa.array([source] * len(records)))
            table = table.append_column("_ingested_at", pa.array([ingested_at_iso] * len(records)))
            files += 1
            pq.write_table(table, tmp / f"part-{files:05d}.parquet")
            rows += len(records)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise

    if rows == 0:
        shutil.rmtree(tmp)
        return WriteResult(rows=0, files=0, partition=None)

    if partition.exists():
        shutil.rmtree(partition)
    tmp.rename(partition)
    return WriteResult(rows=rows, files=files, partition=partition)
