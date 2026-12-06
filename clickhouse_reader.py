"""Read-only ClickHouse access for the WMS API.

DuckDB remains the source of truth for ingestion and mart construction.
This module is used only when TSD_CLICKHOUSE_READ_ENABLED=1.
"""
from __future__ import annotations

import os
import re
from collections.abc import Iterator, Mapping
from typing import Any

import clickhouse_connect
from dotenv import load_dotenv

load_dotenv()


def _env_bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _ident(value: str) -> str:
    """Validate identifiers before using them in SQL identifiers."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value or ""):
        raise ValueError(f"Invalid ClickHouse identifier: {value!r}")
    return value


def clickhouse_read_enabled() -> bool:
    """Whether API analytical reads should use ClickHouse."""
    return _env_bool("TSD_CLICKHOUSE_READ_ENABLED", False)


class ClickHouseReader:
    """Short-lived ClickHouse client for API requests.

    Query values must use ClickHouse named parameters, for example:
    WHERE request_id = {request_id:Int64}, parameters={"request_id": 123}.
    SQL identifiers are configured separately and validated at initialization.
    """

    def __init__(self) -> None:
        self.database = _ident(os.getenv("TSD_CLICKHOUSE_DATABASE", "log_1c"))
        self.pairs_table = _ident(
            os.getenv("TSD_CLICKHOUSE_PAIRS_TABLE", "jr_events_wms_pairs")
        )
        self.errors_table = _ident(
            os.getenv("TSD_CLICKHOUSE_ERRORS_TABLE", "jr_events_wms_errors")
        )
        self.sync_state_table = _ident(
            os.getenv("TSD_CLICKHOUSE_SYNC_STATE_TABLE", "jr_events_wms_sync_state")
        )
        if len({self.pairs_table, self.errors_table, self.sync_state_table}) != 3:
            raise ValueError("ClickHouse mart table names must be distinct")

        self.client = clickhouse_connect.get_client(
            host=os.getenv("TSD_CLICKHOUSE_HOST", "localhost"),
            port=int(os.getenv("TSD_CLICKHOUSE_PORT", "8123")),
            username=os.getenv("TSD_CLICKHOUSE_USER", "default"),
            password=os.getenv("TSD_CLICKHOUSE_PASSWORD", ""),
            database=os.getenv("TSD_CLICKHOUSE_CLIENT_DATABASE", self.database),
            secure=_env_bool("TSD_CLICKHOUSE_SECURE", False),
            connect_timeout=int(os.getenv("TSD_CLICKHOUSE_CONNECT_TIMEOUT", "10")),
            send_receive_timeout=int(
                os.getenv("TSD_CLICKHOUSE_SEND_RECEIVE_TIMEOUT", "300")
            ),
        )

    @property
    def pairs(self) -> str:
        return f"{self.database}.{self.pairs_table}"

    @property
    def errors(self) -> str:
        return f"{self.database}.{self.errors_table}"

    @property
    def sync_state(self) -> str:
        return f"{self.database}.{self.sync_state_table}"

    def query(
        self, sql: str, parameters: Mapping[str, Any] | None = None
    ) -> Any:
        return self.client.query(sql, parameters=dict(parameters or {}))

    def rows(
        self, sql: str, parameters: Mapping[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        result = self.query(sql, parameters)
        return [
            dict(zip(result.column_names, row))
            for row in result.result_rows
        ]

    def one(
        self, sql: str, parameters: Mapping[str, Any] | None = None
    ) -> tuple | None:
        result = self.query(sql, parameters)
        return result.result_rows[0] if result.result_rows else None

    def iter_row_blocks(
        self, sql: str, parameters: Mapping[str, Any] | None = None
    ) -> Iterator[list[tuple]]:
        """Yield result blocks without loading the complete result into RAM."""
        with self.client.query_row_block_stream(
            sql, parameters=dict(parameters or {})
        ) as stream:
            for block in stream:
                yield block

    def close(self) -> None:
        self.client.close()

    def __enter__(self) -> "ClickHouseReader":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
