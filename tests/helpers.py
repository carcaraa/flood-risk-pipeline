from __future__ import annotations

from urllib.parse import parse_qs, urlparse


def make_claim(i: int, as_of: str = "2026-11-16T00:00:00.000Z", state: str = "NJ") -> dict:
    """A trimmed-down NFIP claim with the fields the pipeline relies on."""
    return {
        "id": f"claim-{i:04d}",
        "asOfDate": as_of,
        "state": state,
        "reportedZipCode": "07732",
        "dateOfLoss": "2012-10-29T00:00:00.000Z",
        "amountPaidOnBuildingClaim": 1000.0 + i,
    }


def probe(as_of: str) -> dict:
    """API response to the 'which snapshot is current?' request."""
    return {"NfipClaims": [{"asOfDate": as_of}]}


def query(call) -> dict[str, str]:
    """Query-string params of a recorded `responses` call, flattened."""
    return {k: v[0] for k, v in parse_qs(urlparse(call.request.url).query).items()}
