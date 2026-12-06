"""Command-line entry point: `flood-pipeline ingest nfip-claims --state NJ`."""

from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path

from flood_pipeline.ingestion.openfema import DATASETS, MAX_PAGE_SIZE, OpenFemaClient
from flood_pipeline.ingestion.pipeline import run_ingestion
from flood_pipeline.ingestion.state import WatermarkStore


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="flood-pipeline")
    sub = parser.add_subparsers(dest="command", required=True)

    ingest = sub.add_parser("ingest", help="Extract an OpenFEMA dataset to raw Parquet")
    ingest.add_argument("dataset", choices=sorted(DATASETS))
    ingest.add_argument("--state", help="Two-letter state code, e.g. NJ (default: all states)")
    ingest.add_argument("--max-pages", type=int, help="Stop after N pages (sample run)")
    ingest.add_argument("--page-size", type=int, default=MAX_PAGE_SIZE)
    ingest.add_argument(
        "--full-refresh",
        action="store_true",
        help="Download again even if the snapshot is already loaded",
    )
    ingest.add_argument(
        "--data-dir",
        type=Path,
        default=Path(os.environ.get("FLOOD_DATA_DIR", "data")),
        help="Root folder for raw data and state (env: FLOOD_DATA_DIR)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    if args.command == "ingest":
        result = run_ingestion(
            dataset_key=args.dataset,
            client=OpenFemaClient(page_size=args.page_size),
            data_dir=args.data_dir,
            store=WatermarkStore(args.data_dir / "state" / "watermarks.json"),
            state=args.state,
            max_pages=args.max_pages,
            full_refresh=args.full_refresh,
        )
        if result.skipped:
            print(f"{result.dataset}: snapshot {result.snapshot} already loaded, nothing to do")
        else:
            print(
                f"{result.dataset}: {result.rows} rows -> {result.partition} "
                f"(snapshot {result.snapshot}, saved={result.saved})"
            )
    return 0


if __name__ == "__main__":
    sys.exit(main())
