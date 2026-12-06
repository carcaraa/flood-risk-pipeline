"""Snapshot extract-load for OpenFEMA datasets.

NFIP datasets are republished as a whole, with every record stamped with the
same `asOfDate`. So instead of loading increments, each run asks which snapshot
is current and downloads it only if it hasn't been loaded yet.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from flood_pipeline.ingestion.openfema import DATASETS, Dataset, OpenFemaClient, Record
from flood_pipeline.ingestion.state import WatermarkStore
from flood_pipeline.ingestion.writer import write_partition

logger = logging.getLogger(__name__)


class SnapshotChangedError(RuntimeError):
    """FEMA published a new snapshot while the previous one was being downloaded."""


@dataclass(frozen=True)
class IngestionResult:
    dataset: str
    snapshot: str
    rows: int
    partition: Path | None
    saved: bool
    skipped: bool


def snapshot_key(dataset_key: str, state: str | None) -> str:
    """Each scope (all states vs a single state) remembers its own last snapshot."""
    return f"{dataset_key}:{state.upper()}" if state else dataset_key


def partition_path(data_dir: Path, dataset_key: str, state: str | None, snapshot: str) -> Path:
    """One folder per snapshot. Reloading the same snapshot replaces its folder."""
    scope = state.upper() if state else "all"
    return data_dir / "raw" / dataset_key / f"scope={scope}" / f"snapshot={snapshot[:10]}"


def _same_snapshot_only(
    pages: Iterator[list[Record]], dataset: Dataset, snapshot: str
) -> Iterator[list[Record]]:
    """Pass pages through, failing as soon as a record belongs to another snapshot.

    A full download takes minutes. If FEMA republishes in the meantime, the
    remaining pages come from the new snapshot and $skip paging over a changed
    dataset can also skip or repeat rows. Stopping here makes the writer throw
    away the partial partition instead of saving a mix of both.
    """
    for records in pages:
        for record in records:
            found = record.get(dataset.snapshot_field)
            if found != snapshot:
                raise SnapshotChangedError(
                    f"{dataset.entity}: expected snapshot {snapshot}, found {found}. "
                    "FEMA probably republished the dataset mid-download; run again."
                )
        yield records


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
    key = snapshot_key(dataset_key, state)
    now = now or datetime.now(UTC)

    snapshot = client.current_snapshot(dataset)
    loaded = store.get(key)
    logger.info("%s: current snapshot %s, last loaded %s", key, snapshot, loaded or "none")

    if snapshot == loaded and not full_refresh:
        logger.info("%s: snapshot already loaded, nothing to do", key)
        return IngestionResult(
            dataset=dataset_key,
            snapshot=snapshot,
            rows=0,
            partition=None,
            saved=False,
            skipped=True,
        )

    pages = client.iter_pages(dataset, state=state, max_pages=max_pages)
    result = write_partition(
        _same_snapshot_only(pages, dataset, snapshot),
        partition=partition_path(data_dir, dataset_key, state, snapshot),
        source=dataset.url,
        ingested_at=now,
    )

    # A capped run (--max-pages) is only a sample of the snapshot. Saving it as
    # loaded would make the next full run skip the download.
    saved = result.rows > 0 and max_pages is None
    if saved:
        store.set(key, snapshot)
    elif max_pages is not None:
        logger.info("Sample run (--max-pages): snapshot not marked as loaded")

    logger.info("Wrote %d rows to %s", result.rows, result.partition)
    return IngestionResult(
        dataset=dataset_key,
        snapshot=snapshot,
        rows=result.rows,
        partition=result.partition,
        saved=saved,
        skipped=False,
    )
