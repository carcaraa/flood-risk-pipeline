from __future__ import annotations

import pytest
import requests
import responses

from flood_pipeline.ingestion.openfema import (
    NFIP_CLAIMS,
    OpenFemaClient,
    OpenFemaError,
    build_filter,
)
from tests.helpers import make_claim, query

URL = NFIP_CLAIMS.url


def page(records: list[dict]) -> dict:
    return {"NfipClaims": records}


# --- build_filter -----------------------------------------------------------


def test_build_filter_empty_when_no_constraints():
    assert build_filter("asOfDate", None, None) is None


def test_build_filter_combines_watermark_and_state():
    expr = build_filter("asOfDate", "2026-11-16T00:00:00.000Z", "nj")
    assert expr == "asOfDate ge '2026-11-16T00:00:00.000Z' and state eq 'NJ'"


@pytest.mark.parametrize("bad_state", ["N", "NJX", "N'", "1A"])
def test_build_filter_rejects_invalid_state(bad_state):
    with pytest.raises(ValueError, match="state"):
        build_filter("asOfDate", None, bad_state)


@pytest.mark.parametrize("bad_since", ["2026-11-16", "yesterday", "2026-11-16T00:00:00' or 1 eq 1"])
def test_build_filter_rejects_invalid_timestamp(bad_since):
    with pytest.raises(ValueError, match="since"):
        build_filter("asOfDate", bad_since, None)


# --- pagination ---------------------------------------------------------------


@responses.activate
def test_paginates_until_short_page():
    responses.get(URL, json=page([make_claim(1), make_claim(2)]))
    responses.get(URL, json=page([make_claim(3), make_claim(4)]))
    responses.get(URL, json=page([make_claim(5)]))

    pages = list(OpenFemaClient(page_size=2).iter_pages(NFIP_CLAIMS))

    assert [len(p) for p in pages] == [2, 2, 1]
    assert [query(c)["$skip"] for c in responses.calls] == ["0", "2", "4"]
    first = query(responses.calls[0])
    assert first["$top"] == "2"
    assert first["$orderby"] == "id"
    assert "$filter" not in first


@responses.activate
def test_stops_on_empty_page():
    responses.get(URL, json=page([make_claim(1), make_claim(2)]))
    responses.get(URL, json=page([]))

    pages = list(OpenFemaClient(page_size=2).iter_pages(NFIP_CLAIMS))

    assert len(pages) == 1
    assert len(responses.calls) == 2


@responses.activate
def test_max_pages_caps_requests():
    for _ in range(5):
        responses.get(URL, json=page([make_claim(1), make_claim(2)]))

    pages = list(OpenFemaClient(page_size=2).iter_pages(NFIP_CLAIMS, max_pages=2))

    assert len(pages) == 2
    assert len(responses.calls) == 2


@responses.activate
def test_sends_filter_for_incremental_scoped_run():
    responses.get(URL, json=page([]))

    list(OpenFemaClient().iter_pages(NFIP_CLAIMS, since="2026-11-16T00:00:00.000Z", state="tx"))

    assert query(responses.calls[0])["$filter"] == (
        "asOfDate ge '2026-11-16T00:00:00.000Z' and state eq 'TX'"
    )


@responses.activate
def test_missing_entity_key_is_an_error():
    responses.get(URL, json={"FimaNfipClaims": []})

    with pytest.raises(OpenFemaError, match="NfipClaims"):
        list(OpenFemaClient().iter_pages(NFIP_CLAIMS))


# --- retries ------------------------------------------------------------------


@responses.activate
def test_retries_transient_errors_with_exponential_backoff(no_sleep):
    responses.get(URL, status=503)
    responses.get(URL, status=429)
    responses.get(URL, json=page([make_claim(1)]))

    client = OpenFemaClient(backoff_seconds=1.0, sleep=no_sleep.append)
    pages = list(client.iter_pages(NFIP_CLAIMS))

    assert len(pages) == 1
    assert no_sleep == [1.0, 2.0]


@responses.activate
def test_retries_network_errors(no_sleep):
    responses.get(URL, body=requests.ConnectionError("reset"))
    responses.get(URL, json=page([make_claim(1)]))

    client = OpenFemaClient(sleep=no_sleep.append)

    assert len(list(client.iter_pages(NFIP_CLAIMS))) == 1
    assert len(no_sleep) == 1


@responses.activate
def test_gives_up_after_max_retries(no_sleep):
    for _ in range(3):
        responses.get(URL, status=500)

    client = OpenFemaClient(max_retries=2, sleep=no_sleep.append)

    with pytest.raises(OpenFemaError, match="Giving up after 3 attempts"):
        list(client.iter_pages(NFIP_CLAIMS))
    assert len(responses.calls) == 3


@responses.activate
def test_client_errors_are_not_retried(no_sleep):
    responses.get(URL, status=400, body="bad $filter")

    client = OpenFemaClient(sleep=no_sleep.append)

    with pytest.raises(OpenFemaError, match="HTTP 400"):
        list(client.iter_pages(NFIP_CLAIMS))
    assert no_sleep == []


def test_page_size_must_respect_api_limit():
    with pytest.raises(ValueError):
        OpenFemaClient(page_size=10_001)
