"""Incremental extract-load for OpenFEMA datasets."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from flood_pipeline.ingestion.openfema import DATASETS, OpenFemaClient, Record
from flood_pipeline.ingestion.state import WatermarkStore
from flood_pipeline.ingestion.writer import write_partition

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class IngestionResult:
    dataset: str
    since: str | None
    rows: int
    partition: Path | None
    new_watermark: str | None
    watermark_saved: bool


def watermark_key(dataset_key: str, state: str | None) -> str:
    """Each scope (all states vs a single state) keeps its own watermark."""
    return f"{dataset_key}:{state.upper()}" if state else dataset_key


def partition_path(data_dir: Path, dataset_key: str, state: str | None, since: str | None) -> Path:
    """Partition is keyed by the extraction window, not the run date.

    Same inputs -> same partition, so retries overwrite instead of duplicating,
    and two runs on the same day with different windows never clobber each other.
    """
    scope = state.upper() if state else "all"
    window = since.replace(":", "-") if since else "full"
    return data_dir / "raw" / dataset_key / f"scope={scope}" / f"since={window}"


def run_ingestion(
    dataset_key: str,
    *,
    client: OpenFemaClient,
    data_dir: Path,
    store: WatermarkStore,
    state: str | None = None,
    max_pages: int | None = None,
    full_refresh: bool = False,
    now: datetime | None = None,
) -> IngestionResult:
    dataset = DATASETS[dataset_key]
    key = watermark_key(dataset_key, state)
    since = None if full_refresh else store.get(key)
    now = now or datetime.now(UTC)

    logger.info("Ingesting %s (scope=%s, since=%s)", dataset_key, state or "all", since or "full")

    max_seen: list[str] = []  # mutable holder updated while pages stream through

    def tracked(pages: Iterator[list[Record]]) -> Iterator[list[Record]]:
        for records in pages:
            values = [r[dataset.watermark_field] for r in records if r.get(dataset.watermark_field)]
            if values:
                candidate = max(values)  # ISO-8601 UTC strings sort chronologically
                if not max_seen or candidate > max_seen[0]:
                    max_seen[:] = [candidate]
            yield records

    result = write_partition(
        tracked(client.iter_pages(dataset, since=since, state=state, max_pages=max_pages)),
        partition=partition_path(data_dir, dataset_key, state, since),
        source=dataset.url,
        ingested_at=now,
    )

    new_watermark = max_seen[0] if max_seen else None
    # A capped run (--max-pages) is a sample: pages are ordered by id, not by
    # date, so saving its watermark would make the next run skip older rows.
    save = new_watermark is not None and max_pages is None
    if save:
        store.set(key, new_watermark)
    elif max_pages is not None:
        logger.info("Sample run (--max-pages): watermark not saved")

    logger.info("Wrote %d rows to %s", result.rows, result.partition)
    return IngestionResult(
        dataset=dataset_key,
        since=since,
        rows=result.rows,
        partition=result.partition,
        new_watermark=new_watermark,
        watermark_saved=save,
    )
