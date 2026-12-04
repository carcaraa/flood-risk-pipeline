from __future__ import annotations

from datetime import UTC, datetime

import pyarrow.parquet as pq
import pytest

from flood_pipeline.ingestion.state import WatermarkStore
from flood_pipeline.ingestion.writer import write_partition
from tests.helpers import make_claim

NOW = datetime(2026, 12, 5, 12, 0, tzinfo=UTC)


def test_writes_one_file_per_page_with_lineage_columns(tmp_path):
    partition = tmp_path / "since=full"
    pages = [[make_claim(1), make_claim(2)], [make_claim(3)]]

    result = write_partition(pages, partition, source="src-url", ingested_at=NOW)

    assert result.rows == 3
    assert result.files == 2
    table = pq.read_table(partition)
    assert table.num_rows == 3
    assert set(table.column("_source").to_pylist()) == {"src-url"}
    assert set(table.column("_ingested_at").to_pylist()) == {NOW.isoformat()}


def test_rerun_replaces_partition_instead_of_duplicating(tmp_path):
    partition = tmp_path / "since=full"
    write_partition([[make_claim(1)], [make_claim(2)]], partition, "s", NOW)

    write_partition([[make_claim(1)]], partition, "s", NOW)

    assert sorted(p.name for p in partition.iterdir()) == ["part-00001.parquet"]
    assert pq.read_table(partition).num_rows == 1


def test_failed_run_leaves_previous_partition_untouched(tmp_path):
    partition = tmp_path / "since=full"
    write_partition([[make_claim(1), make_claim(2)]], partition, "s", NOW)

    def exploding_pages():
        yield [make_claim(9)]
        raise RuntimeError("API died mid-run")

    with pytest.raises(RuntimeError):
        write_partition(exploding_pages(), partition, "s", NOW)

    assert pq.read_table(partition).num_rows == 2
    assert not (tmp_path / "since=full.inprogress").exists()


def test_no_records_creates_no_partition(tmp_path):
    partition = tmp_path / "since=full"

    result = write_partition([], partition, "s", NOW)

    assert result.rows == 0
    assert result.partition is None
    assert not partition.exists()


def test_watermark_store_roundtrip(tmp_path):
    path = tmp_path / "state" / "watermarks.json"
    store = WatermarkStore(path)
    assert store.get("nfip-claims") is None

    store.set("nfip-claims", "2026-11-16T00:00:00.000Z")
    store.set("nfip-claims:NJ", "2026-10-01T00:00:00.000Z")

    reopened = WatermarkStore(path)
    assert reopened.get("nfip-claims") == "2026-11-16T00:00:00.000Z"
    assert reopened.get("nfip-claims:NJ") == "2026-10-01T00:00:00.000Z"
    assert list(path.parent.glob("*.tmp")) == []
