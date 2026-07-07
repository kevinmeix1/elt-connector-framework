from __future__ import annotations

import csv
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable


class TransientApiError(RuntimeError):
    pass


class RateLimitError(RuntimeError):
    def __init__(self, retry_after_seconds: float = 0.01):
        super().__init__("rate limit exceeded")
        self.retry_after_seconds = retry_after_seconds


@dataclass
class SyncRequest:
    cursor: str | None = None
    sync_mode: str = "incremental"
    page_size: int = 100


@dataclass
class ConnectorPage:
    records: list[dict]
    next_page_token: str | None = None


class BaseConnector(ABC):
    stream: str
    cursor_field: str
    primary_key: list[str]

    @abstractmethod
    def read_page(self, request: SyncRequest, page_token: str | None = None) -> ConnectorPage:
        raise NotImplementedError

    def read(self, cursor: str | None = None, *, sync_mode: str = "incremental", page_size: int = 100) -> list[dict]:
        request = SyncRequest(cursor=cursor, sync_mode=sync_mode, page_size=page_size)
        rows: list[dict] = []
        page_token: str | None = None
        while True:
            page = self.read_page(request, page_token)
            rows.extend(page.records)
            if page.next_page_token is None:
                break
            page_token = page.next_page_token
        return rows


class CsvIncrementalConnector(BaseConnector):
    def __init__(self, stream: str, path: str | Path, cursor_field: str = "updated_at", primary_key: list[str] | None = None):
        self.stream = stream
        self.path = Path(path)
        self.cursor_field = cursor_field
        self.primary_key = primary_key or ["id"]

    def read_page(self, request: SyncRequest, page_token: str | None = None) -> ConnectorPage:
        with self.path.open(encoding="utf-8") as handle:
            rows = list(csv.DictReader(handle))
        if request.sync_mode != "full_refresh" and request.cursor is not None:
            rows = [row for row in rows if row[self.cursor_field] > request.cursor]
        start = int(page_token or 0)
        end = start + request.page_size
        next_token = str(end) if end < len(rows) else None
        return ConnectorPage(records=rows[start:end], next_page_token=next_token)


class FakeApiClient:
    def __init__(
        self,
        records: list[dict],
        *,
        fail_once_pages: Iterable[int] | None = None,
        rate_limit_pages: Iterable[int] | None = None,
    ):
        self.records = sorted(records, key=lambda row: str(row.get("updated_at", "")))
        self.fail_once_pages = set(fail_once_pages or [])
        self.rate_limit_pages = set(rate_limit_pages or [])
        self.page_calls: dict[int, int] = {}

    def fetch(self, *, cursor: str | None, cursor_field: str, page: int, page_size: int, full_refresh: bool) -> dict:
        self.page_calls[page] = self.page_calls.get(page, 0) + 1
        if page in self.rate_limit_pages and self.page_calls[page] == 1:
            raise RateLimitError(0.01)
        if page in self.fail_once_pages and self.page_calls[page] == 1:
            raise TransientApiError(f"transient upstream failure on page {page}")

        rows = self.records
        if not full_refresh and cursor is not None:
            rows = [row for row in rows if str(row[cursor_field]) > cursor]
        start = page * page_size
        end = start + page_size
        next_page = page + 1 if end < len(rows) else None
        return {"records": rows[start:end], "next_page": next_page}


class FakeApiConnector(BaseConnector):
    def __init__(
        self,
        stream: str,
        records: list[dict],
        *,
        cursor_field: str = "updated_at",
        primary_key: list[str] | None = None,
        fail_once_pages: Iterable[int] | None = None,
        rate_limit_pages: Iterable[int] | None = None,
        min_interval_seconds: float = 0.0,
    ):
        self.stream = stream
        self.cursor_field = cursor_field
        self.primary_key = primary_key or [f"{stream[:-1]}_id"]
        self.client = FakeApiClient(records, fail_once_pages=fail_once_pages, rate_limit_pages=rate_limit_pages)
        self.min_interval_seconds = min_interval_seconds
        self.last_request_at = 0.0

    def _apply_rate_limit(self) -> None:
        if self.min_interval_seconds <= 0:
            return
        now = time.monotonic()
        elapsed = now - self.last_request_at
        if elapsed < self.min_interval_seconds:
            time.sleep(self.min_interval_seconds - elapsed)
        self.last_request_at = time.monotonic()

    def read_page(self, request: SyncRequest, page_token: str | None = None) -> ConnectorPage:
        self._apply_rate_limit()
        page_number = int(page_token or 0)
        response = self.client.fetch(
            cursor=request.cursor,
            cursor_field=self.cursor_field,
            page=page_number,
            page_size=request.page_size,
            full_refresh=request.sync_mode == "full_refresh",
        )
        return ConnectorPage(
            records=response["records"],
            next_page_token=str(response["next_page"]) if response["next_page"] is not None else None,
        )
