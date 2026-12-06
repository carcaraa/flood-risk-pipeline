from __future__ import annotations

from datetime import UTC, datetime

import pyarrow.parquet as pq
import pytest
import responses

from flood_pipeline.cli import main
from flood_pipeline.ingestion.openfema import NFIP_CLAIMS, OpenFemaClient
from flood_pipeline.ingestion.pipeline import (
    SnapshotChangedError,
    partition_path,
    run_ingestion,
    snapshot_key,
)
from flood_pipeline.ingestion.state import WatermarkStore
from tests.helpers import make_claim, probe, query

URL = NFIP_CLAIMS.url
NOW = datetime(2026, 12, 5, 12, 0, tzinfo=UTC)
NOV = "2026-11-16T00:00:00.000Z"
DEC = "2026-12-01T00:00:00.000Z"

# Every run makes a probe request first ("which snapshot is current?"), then
# downloads pages only if needed. `responses` answers in registration order, so
# the probe is always registered first: calls[0] is the probe, calls[1] the
# first page of data.


def store_for(tmp_path) -> WatermarkStore:
    return WatermarkStore(tmp_path / "state" / "watermarks.json")


def ingest(tmp_path, store, **kwargs):
    kwargs.setdefault("client", OpenFemaClient())
    return run_ingestion("nfip-claims", data_dir=tmp_path, store=store, now=NOW, **kwargs)


@responses.activate
def test_first_run_loads_current_snapshot(tmp_path):
    responses.get(URL, json=probe(NOV))
    responses.get(URL, json={"NfipClaims": [make_claim(1), make_claim(2)]})
    store = store_for(tmp_path)

    result = ingest(tmp_path, store)

    assert result.snapshot == NOV
    assert result.skipped is False
    assert result.rows == 2
    assert result.partition == tmp_path / "raw/nfip-claims/scope=all/snapshot=2026-11-16"
    assert result.saved is True
    assert store.get("nfip-claims") == NOV
    assert "$filter" not in query(responses.calls[1])  # a snapshot is always downloaded whole


@responses.activate
def test_same_snapshot_is_skipped(tmp_path):
    store = store_for(tmp_path)
    store.set("nfip-claims", NOV)
    responses.get(URL, json=probe(NOV))

    result = ingest(tmp_path, store)

    assert len(responses.calls) == 1  # only the probe, no download
    assert result.skipped is True
    assert result.rows == 0
    assert result.partition is None
    assert store.get("nfip-claims") == NOV


@responses.activate
def test_new_snapshot_is_loaded_into_its_own_partition(tmp_path):
    store = store_for(tmp_path)
    store.set("nfip-claims", NOV)
    responses.get(URL, json=probe(DEC))
    responses.get(URL, json={"NfipClaims": [make_claim(1, as_of=DEC)]})

    result = ingest(tmp_path, store)

    assert result.skipped is False
    assert result.partition.name == "snapshot=2026-12-01"
    assert pq.read_table(result.partition).num_rows == 1
    assert store.get("nfip-claims") == DEC


@responses.activate
def test_full_refresh_reloads_same_snapshot(tmp_path):
    store = store_for(tmp_path)
    store.set("nfip-claims", NOV)
    responses.get(URL, json=probe(NOV))
    responses.get(URL, json={"NfipClaims": [make_claim(1)]})

    result = ingest(tmp_path, store, full_refresh=True)

    assert len(responses.calls) == 2  # probe + download, even though nothing changed
    assert result.skipped is False
    assert result.rows == 1


@responses.activate
def test_sample_run_does_not_save_snapshot(tmp_path):
    responses.get(URL, json=probe(NOV))
    responses.get(URL, json={"NfipClaims": [make_claim(1), make_claim(2)]})
    store = store_for(tmp_path)

    result = ingest(tmp_path, store, client=OpenFemaClient(page_size=2), max_pages=1)

    assert result.rows == 2
    assert result.saved is False
    assert store.get("nfip-claims") is None  # next full run must not be skipped


@responses.activate
def test_snapshot_change_mid_download_aborts_and_keeps_nothing(tmp_path):
    responses.get(URL, json=probe(NOV))
    responses.get(URL, json={"NfipClaims": [make_claim(1), make_claim(2)]})
    responses.get(URL, json={"NfipClaims": [make_claim(3, as_of=DEC)]})  # FEMA published
    store = store_for(tmp_path)

    with pytest.raises(SnapshotChangedError, match="2026-12-01"):
        ingest(tmp_path, store, client=OpenFemaClient(page_size=2))

    scope_dir = tmp_path / "raw/nfip-claims/scope=all"
    assert not (scope_dir / "snapshot=2026-11-16").exists()
    assert not (scope_dir / "snapshot=2026-11-16.inprogress").exists()
    assert store.get("nfip-claims") is None


def test_state_scoped_runs_keep_separate_keys_and_partitions(tmp_path):
    assert snapshot_key("nfip-claims", "nj") == "nfip-claims:NJ"
    assert snapshot_key("nfip-claims", None) == "nfip-claims"
    assert partition_path(tmp_path, "nfip-claims", "nj", NOV) == (
        tmp_path / "raw/nfip-claims/scope=NJ/snapshot=2026-11-16"
    )


@responses.activate
def test_cli_end_to_end(tmp_path, capsys):
    responses.get(URL, json=probe(NOV))
    responses.get(URL, json={"NfipClaims": [make_claim(1, state="NJ")]})

    exit_code = main(["ingest", "nfip-claims", "--state", "NJ", "--data-dir", str(tmp_path)])

    assert exit_code == 0
    assert "nfip-claims: 1 rows" in capsys.readouterr().out
    assert query(responses.calls[1])["$filter"] == "state eq 'NJ'"
    assert (tmp_path / "raw/nfip-claims/scope=NJ/snapshot=2026-11-16").is_dir()
    assert store_for(tmp_path).get("nfip-claims:NJ") == NOV


@responses.activate
def test_cli_reports_skipped_snapshot(tmp_path, capsys):
    store_for(tmp_path).set("nfip-claims", NOV)
    responses.get(URL, json=probe(NOV))

    exit_code = main(["ingest", "nfip-claims", "--data-dir", str(tmp_path)])

    assert exit_code == 0
    assert "already loaded, nothing to do" in capsys.readouterr().out
