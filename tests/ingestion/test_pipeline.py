from __future__ import annotations

from datetime import UTC, datetime

import pyarrow.parquet as pq
import responses

from flood_pipeline.cli import main
from flood_pipeline.ingestion.openfema import NFIP_CLAIMS, OpenFemaClient
from flood_pipeline.ingestion.pipeline import partition_path, run_ingestion, watermark_key
from flood_pipeline.ingestion.state import WatermarkStore
from tests.helpers import make_claim, query

URL = NFIP_CLAIMS.url
NOW = datetime(2026, 12, 5, 12, 0, tzinfo=UTC)


def store_for(tmp_path) -> WatermarkStore:
    return WatermarkStore(tmp_path / "state" / "watermarks.json")


@responses.activate
def test_first_run_is_full_load_and_saves_max_watermark(tmp_path):
    responses.get(
        URL,
        json={
            "NfipClaims": [
                make_claim(1, as_of="2026-10-01T00:00:00.000Z"),
                make_claim(2, as_of="2026-11-16T00:00:00.000Z"),
            ]
        },
    )
    store = store_for(tmp_path)

    result = run_ingestion(
        "nfip-claims", client=OpenFemaClient(), data_dir=tmp_path, store=store, now=NOW
    )

    assert result.since is None
    assert result.rows == 2
    assert result.partition == tmp_path / "raw/nfip-claims/scope=all/since=full"
    assert store.get("nfip-claims") == "2026-11-16T00:00:00.000Z"
    assert "$filter" not in query(responses.calls[0])


@responses.activate
def test_second_run_is_incremental_and_writes_new_partition(tmp_path):
    store = store_for(tmp_path)
    store.set("nfip-claims", "2026-11-16T00:00:00.000Z")
    responses.get(URL, json={"NfipClaims": [make_claim(3, as_of="2026-12-01T00:00:00.000Z")]})

    result = run_ingestion(
        "nfip-claims", client=OpenFemaClient(), data_dir=tmp_path, store=store, now=NOW
    )

    assert query(responses.calls[0])["$filter"] == "asOfDate ge '2026-11-16T00:00:00.000Z'"
    assert result.partition.name == "since=2026-11-16T00-00-00.000Z"
    assert pq.read_table(result.partition).num_rows == 1
    assert store.get("nfip-claims") == "2026-12-01T00:00:00.000Z"


@responses.activate
def test_sample_run_does_not_move_watermark(tmp_path):
    responses.get(URL, json={"NfipClaims": [make_claim(1), make_claim(2)]})
    store = store_for(tmp_path)

    result = run_ingestion(
        "nfip-claims",
        client=OpenFemaClient(page_size=2),
        data_dir=tmp_path,
        store=store,
        max_pages=1,
        now=NOW,
    )

    assert result.rows == 2
    assert result.watermark_saved is False
    assert store.get("nfip-claims") is None


@responses.activate
def test_full_refresh_ignores_saved_watermark(tmp_path):
    store = store_for(tmp_path)
    store.set("nfip-claims", "2026-11-16T00:00:00.000Z")
    responses.get(URL, json={"NfipClaims": []})

    result = run_ingestion(
        "nfip-claims",
        client=OpenFemaClient(),
        data_dir=tmp_path,
        store=store,
        full_refresh=True,
        now=NOW,
    )

    assert result.since is None
    assert "$filter" not in query(responses.calls[0])
    assert store.get("nfip-claims") == "2026-11-16T00:00:00.000Z"  # nothing new, unchanged


def test_state_scoped_runs_keep_separate_watermarks_and_partitions(tmp_path):
    assert watermark_key("nfip-claims", "nj") == "nfip-claims:NJ"
    assert watermark_key("nfip-claims", None) == "nfip-claims"
    assert partition_path(tmp_path, "nfip-claims", "nj", None) == (
        tmp_path / "raw/nfip-claims/scope=NJ/since=full"
    )


@responses.activate
def test_cli_end_to_end(tmp_path, capsys):
    responses.get(URL, json={"NfipClaims": [make_claim(1, state="NJ")]})

    exit_code = main(["ingest", "nfip-claims", "--state", "NJ", "--data-dir", str(tmp_path)])

    assert exit_code == 0
    assert "nfip-claims: 1 rows" in capsys.readouterr().out
    assert (tmp_path / "raw/nfip-claims/scope=NJ/since=full").is_dir()
    assert store_for(tmp_path).get("nfip-claims:NJ") == "2026-11-16T00:00:00.000Z"
