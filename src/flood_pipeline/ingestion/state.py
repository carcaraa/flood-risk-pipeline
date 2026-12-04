"""Watermark store: remembers how far each incremental load has progressed.

Local JSON file for now. The interface is small on purpose so it can be swapped
for an S3- or Snowflake-backed store later without touching the pipeline.
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path


class WatermarkStore:
    def __init__(self, path: Path) -> None:
        self.path = path

    def _read(self) -> dict[str, str]:
        if not self.path.exists():
            return {}
        return json.loads(self.path.read_text(encoding="utf-8"))

    def get(self, key: str) -> str | None:
        return self._read().get(key)

    def set(self, key: str, value: str) -> None:
        data = self._read()
        data[key] = value
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # Atomic write: a crash mid-write never leaves a corrupt state file.
        fd, tmp = tempfile.mkstemp(dir=self.path.parent, suffix=".tmp")
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2, sort_keys=True)
        os.replace(tmp, self.path)
