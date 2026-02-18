"""Indexer for Kalshi markets data."""

import os
from pathlib import Path
from typing import Optional

from src.common.indexer import Indexer
from src.common.storage import ParquetStorage
from src.indexers.kalshi.client import KalshiClient

DATA_DIR = Path("data/kalshi/markets")
CURSOR_FILE = Path("data/kalshi/.backfill_cursor")


def _env_int(key: str) -> Optional[int]:
    val = os.environ.get(key)
    return int(val) if val else None


class KalshiMarketsIndexer(Indexer):
    """Fetches and stores Kalshi markets data."""

    def __init__(
        self,
        min_close_ts: Optional[int] = None,
        max_close_ts: Optional[int] = None,
        max_created_ts: Optional[int] = None,
    ):
        super().__init__(
            name="kalshi_markets",
            description="Backfills Kalshi markets data to parquet files",
        )
        self._min_close_ts = min_close_ts or _env_int("KALSHI_MIN_CLOSE_TS")
        self._max_close_ts = max_close_ts or _env_int("KALSHI_MAX_CLOSE_TS")
        self._max_created_ts = max_created_ts or _env_int("KALSHI_MAX_CREATED_TS") or 1764451920

    def run(self) -> None:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        CURSOR_FILE.parent.mkdir(parents=True, exist_ok=True)

        client = KalshiClient()
        storage = ParquetStorage(data_dir=DATA_DIR)

        cursor = None
        if CURSOR_FILE.exists():
            cursor = CURSOR_FILE.read_text().strip() or None
            if cursor:
                print(f"Resuming from cursor: {cursor[:20]}...")

        if self._max_created_ts:
            print(f"Filtering: max_created_ts={self._max_created_ts}")
        if self._max_close_ts:
            print(f"Filtering: max_close_ts={self._max_close_ts}")
        if self._min_close_ts:
            print(f"Filtering: min_close_ts={self._min_close_ts}")

        total = 0
        for markets, next_cursor in client.iter_markets(
            limit=1000,
            cursor=cursor,
            min_close_ts=self._min_close_ts,
            max_close_ts=self._max_close_ts,
            max_created_ts=self._max_created_ts,
        ):
            if markets:
                total_stored = storage.append_markets(markets)
                total += len(markets)
                print(f"Fetched {len(markets)} markets (total: {total}, stored: {total_stored})")

            if next_cursor:
                CURSOR_FILE.write_text(next_cursor)
            else:
                if CURSOR_FILE.exists():
                    CURSOR_FILE.unlink()
                break

        print(f"\nBackfill complete: {total} markets fetched")
