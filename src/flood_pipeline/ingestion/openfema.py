"""Client for the OpenFEMA API.

Docs: https://www.fema.gov/about/openfema/api
No API key is required. Results are paginated with OData-style `$top` / `$skip`.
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
_TIMESTAMP_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,3})?Z$")

Record = dict[str, Any]


class OpenFemaError(RuntimeError):
    """Raised when the API returns an unusable response."""


@dataclass(frozen=True)
class Dataset:
    """An OpenFEMA entity. `watermark_field` drives incremental loads."""

    entity: str
    version: str
    watermark_field: str = "asOfDate"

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


def build_filter(watermark_field: str, since: str | None, state: str | None) -> str | None:
    """Build the OData `$filter` expression.

    Inputs are validated before being interpolated, so the filter cannot be
    injected with arbitrary OData.
    """
    clauses: list[str] = []
    if since is not None:
        if not _TIMESTAMP_RE.match(since):
            raise ValueError(f"`since` must be an ISO-8601 UTC timestamp, got {since!r}")
        # `ge` (not `gt`): asOfDate is coarse, so new rows can share the last
        # watermark value. Re-reading the boundary is safe because the staging
        # layer deduplicates on `id`.
        clauses.append(f"{watermark_field} ge '{since}'")
    if state is not None:
        if not _STATE_RE.match(state):
            raise ValueError(f"`state` must be a two-letter code, got {state!r}")
        clauses.append(f"state eq '{state.upper()}'")
    return " and ".join(clauses) or None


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
            except (requests.ConnectionError, requests.Timeout) as exc:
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

    def iter_pages(
        self,
        dataset: Dataset,
        *,
        since: str | None = None,
        state: str | None = None,
        max_pages: int | None = None,
    ) -> Iterator[list[Record]]:
        """Yield pages of records until the API runs out of data."""
        params: dict[str, Any] = {
            "$top": self.page_size,
            "$orderby": "id",  # stable order so $skip pagination never repeats/skips rows
            "$metadata": "false",
        }
        filter_expr = build_filter(dataset.watermark_field, since, state)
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
