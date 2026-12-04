from __future__ import annotations

import pytest


@pytest.fixture
def no_sleep():
    """Records requested sleeps instead of waiting."""
    waits: list[float] = []
    return waits
