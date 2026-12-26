"""Client for the OpenFEMA API.

Docs: https://www.fema.gov/about/openfema/api
No API key is required. Results are paginated with OData-style `$top` / `$skip`.

NFIP datasets are published as whole snapshots: every record carries the same
`asOfDate`, which changes only when FEMA republishes the dataset.
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

import requests

logger = logging.getLogger(__name__)

BASE_URL = "https://www.fema.gov/api/open"
MAX_PAGE_SIZE = 10_000  # OpenFEMA's upper limit for $top
RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})

_STATE_RE = re.compile(r"^[A-Za-z]{2}$")

Record = dict[str, Any]


class OpenFemaError(RuntimeError):
    """Raised when the API returns an unusable response."""


@dataclass(frozen=True)
class Dataset:
    """An OpenFEMA entity. `snapshot_field` holds the date of the published snapshot."""

    entity: str
    version: str
    snapshot_field: str = "asOfDate"

    @property
    def url(self) -> str:
        return f"{BASE_URL}/{self.version}/{self.entity}"


# v2 ("FimaNfip*") was frozen on 2026-06-01; v3 is the maintained version.
NFIP_CLAIMS = Dataset(entity="NfipClaims", version="v3")
NFIP_POLICIES = Dataset(entity="NfipPolicies", version="v3")

DATASETS: dict[str, Dataset] = {
    "nfip-claims": NFIP_CLAIMS,
    "nfip-policies": NFIP_POLICIES,
}


def build_filter(state: str | None) -> str | None:
    """Build the OData `$filter` expression for a state-scoped run."""
    if state is None:
        return None
    if not _STATE_RE.match(state):
        raise ValueError(f"`state` must be a two-letter code, got {state!r}")
    return f"state eq '{state.upper()}'"


class OpenFemaClient:
    def __init__(
        self,
        *,
        session: requests.Session | None = None,
        page_size: int = MAX_PAGE_SIZE,
        max_retries: int = 4,
        backoff_seconds: float = 2.0,
        timeout_seconds: float = 60.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if not 1 <= page_size <= MAX_PAGE_SIZE:
            raise ValueError(f"page_size must be between 1 and {MAX_PAGE_SIZE}")
        self.session = session or requests.Session()
        self.page_size = page_size
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds
        self.timeout_seconds = timeout_seconds
        self._sleep = sleep  # injectable so tests don't actually wait

    def _get(self, url: str, params: dict[str, Any]) -> dict[str, Any]:
        """GET with exponential backoff on transient failures."""
        for attempt in range(self.max_retries + 1):
            try:
                response = self.session.get(url, params=params, timeout=self.timeout_seconds)
            except (
                requests.ConnectionError,
                requests.Timeout,
                requests.exceptions.ChunkedEncodingError,  # dropped mid-response
            ) as exc:
                error: str = f"network error: {exc}"
            else:
                if response.status_code == 200:  # noqa: PLR2004
                    return response.json()
                if response.status_code not in RETRYABLE_STATUS:
                    raise OpenFemaError(
                        f"HTTP {response.status_code} from {url}: {response.text[:300]}"
                    )
                error = f"HTTP {response.status_code}"

            if attempt == self.max_retries:
                raise OpenFemaError(f"Giving up after {attempt + 1} attempts ({error})")
            wait = self.backoff_seconds * 2**attempt
            logger.warning("Attempt %d failed (%s); retrying in %.1fs", attempt + 1, error, wait)
            self._sleep(wait)

        raise AssertionError("unreachable")  # pragma: no cover

    def current_snapshot(self, dataset: Dataset) -> str:
        """Return the snapshot date of the dataset as published right now."""
        payload = self._get(
            dataset.url,
            {
                "$orderby": f"{dataset.snapshot_field} desc",
                "$top": 1,
                "$select": dataset.snapshot_field,
                "$metadata": "false",
            },
        )
        records = payload.get(dataset.entity)
        if not records:
            raise OpenFemaError(f"Could not read the current snapshot of {dataset.entity}")
        return records[0][dataset.snapshot_field]

    def iter_pages(
        self,
        dataset: Dataset,
        *,
        state: str | None = None,
        max_pages: int | None = None,
    ) -> Iterator[list[Record]]:
        """Yield pages of records until the API runs out of data."""
        params: dict[str, Any] = {
            "$top": self.page_size,
            "$orderby": "id",  # stable order so $skip pagination never repeats/skips rows
            "$metadata": "false",
        }
        filter_expr = build_filter(state)
        if filter_expr:
            params["$filter"] = filter_expr

        skip = 0
        pages = 0
        while max_pages is None or pages < max_pages:
            payload = self._get(dataset.url, {**params, "$skip": skip})
            if dataset.entity not in payload:
                raise OpenFemaError(
                    f"Response has no {dataset.entity!r} key; got keys {sorted(payload)}"
                )
            records: list[Record] = payload[dataset.entity]
            if not records:
                return
            pages += 1
            logger.info(
                "%s page %d: %d records (skip=%d)", dataset.entity, pages, len(records), skip
            )
            yield records
            if len(records) < self.page_size:
                return
            skip += self.page_size
