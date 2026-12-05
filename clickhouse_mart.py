"""ClickHouse publisher for the WMS analytical marts.

DuckDB remains the source of truth. This module deliberately publishes a
consistent full snapshot first; incremental change capture is a separate
step and must not be approximated with rebuild_log timestamps.
"""
from __future__ import annotations

import os
import uuid
from datetime import date, datetime
from pathlib import Path
from typing import Any

import clickhouse_connect


PAIR_COLUMNS = (
    "request_id", "method", "device", "terminal", "request_ts",
    "response_ts", "processing_ms", "elapsed_ms", "pair_status",
    "user_name", "session_id", "connection_id", "request_file",
    "response_file", "request_body_json", "response_body_json", "action",
)
ERROR_COLUMNS = (
    "event_ts", "method", "device", "terminal", "user_name",
    "session_id", "connection_id", "comment_raw", "source_file",
)


def _ident(value: str) -> str:
    """Validate an identifier supplied through environment variables."""
    if not value or not value.replace("_", "").isalnum():
        raise ValueError(f"Invalid ClickHouse identifier: {value!r}")
    return value


def _json_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    import json
    return json.dumps(value, ensure_ascii=False, default=str)


class ClickHouseMartPublisher:
    """Publishes DuckDB marts to ClickHouse using shadow tables and atomic rename."""

    def __init__(self) -> None:
        self.database = _ident(os.getenv("TSD_CLICKHOUSE_DATABASE", "wms"))
        self.pairs_table = _ident(os.getenv("TSD_CLICKHOUSE_PAIRS_TABLE", "wms_pairs"))
        self.errors_table = _ident(os.getenv("TSD_CLICKHOUSE_ERRORS_TABLE", "wms_errors"))
        self.batch_size = max(100, int(os.getenv("TSD_CLICKHOUSE_BATCH_SIZE", "5000")))
        self.client = clickhouse_connect.get_client(
            host=os.getenv("TSD_CLICKHOUSE_HOST", "localhost"),
            port=int(os.getenv("TSD_CLICKHOUSE_PORT", "8123")),
            username=os.getenv("TSD_CLICKHOUSE_USER", "default"),
            password=os.getenv("TSD_CLICKHOUSE_PASSWORD", ""),
            database=os.getenv("TSD_CLICKHOUSE_CLIENT_DATABASE", "default"),
            secure=os.getenv("TSD_CLICKHOUSE_SECURE", "0").lower() in {"1", "true", "yes"},
            connect_timeout=int(os.getenv("TSD_CLICKHOUSE_CONNECT_TIMEOUT", "10")),
            send_receive_timeout=int(os.getenv("TSD_CLICKHOUSE_SEND_RECEIVE_TIMEOUT", "300")),
        )

    def close(self) -> None:
        self.client.close()

    def _create_tables(self, pairs: str, errors: str) -> None:
        self.client.command(f"""
            CREATE TABLE IF NOT EXISTS {self.database}.{pairs} (
                request_id Nullable(Int64),
                method Nullable(String),
                device Nullable(String),
                terminal Nullable(String),
                request_ts Nullable(DateTime64(6)),
                response_ts Nullable(DateTime64(6)),
                processing_ms Nullable(Int32),
                elapsed_ms Nullable(Int32),
                pair_status Nullable(String),
                user_name Nullable(String),
                session_id Nullable(String),
                connection_id Nullable(String),
                request_file Nullable(String),
                response_file Nullable(String),
                request_body_json Nullable(String),
                response_body_json Nullable(String),
                action Nullable(String)
            )
            ENGINE = MergeTree
            PARTITION BY toYYYYMM(ifNull(request_ts, toDateTime64('1970-01-01 00:00:00', 6)))
            ORDER BY (ifNull(request_ts, toDateTime64('1970-01-01 00:00:00', 6)), ifNull(method, ''), ifNull(device, ''), ifNull(action, ''), ifNull(request_id, 0))
        """)
        self.client.command(f"""
            CREATE TABLE IF NOT EXISTS {self.database}.{errors} (
                event_ts Nullable(DateTime64(6)),
                method Nullable(String),
                device Nullable(String),
                terminal Nullable(String),
                user_name Nullable(String),
                session_id Nullable(String),
                connection_id Nullable(String),
                comment_raw Nullable(String),
                source_file Nullable(String)
            )
            ENGINE = MergeTree
            PARTITION BY toYYYYMM(ifNull(event_ts, toDateTime64('1970-01-01 00:00:00', 6)))
            ORDER BY (ifNull(event_ts, toDateTime64('1970-01-01 00:00:00', 6)), ifNull(device, ''), ifNull(method, ''), ifNull(source_file, ''))
        """)

    @staticmethod
    def _normalize_pair(row: tuple) -> tuple:
        values = list(row)
        values[14] = _json_text(values[14])
        values[15] = _json_text(values[15])
        return tuple(values)

    def _fill_table(self, duckdb_connection, source_table: str, target_table: str, columns: tuple[str, ...]) -> int:
        column_sql = ", ".join(columns)
        cursor = duckdb_connection.execute(f"SELECT {column_sql} FROM {source_table}")
        total = 0
        while True:
            batch = cursor.fetchmany(self.batch_size)
            if not batch:
                break
            if source_table == "tsd_pairs_mart":
                batch = [self._normalize_pair(row) for row in batch]
            self.client.insert(
                f"{self.database}.{target_table}",
                batch,
                column_names=list(columns),
            )
            total += len(batch)
        return total

    def publish_snapshot(self, duckdb_connection) -> dict[str, int]:
        """Build shadow tables, fill them, then atomically replace live tables.

        A failed upload leaves the currently published tables untouched.
        """
        suffix = uuid.uuid4().hex[:12]
        pairs_stage = _ident(f"{self.pairs_table}_stage_{suffix}")
        errors_stage = _ident(f"{self.errors_table}_stage_{suffix}")
        pairs_old = _ident(f"{self.pairs_table}_old_{suffix}")
        errors_old = _ident(f"{self.errors_table}_old_{suffix}")

        self.client.command(f"CREATE DATABASE IF NOT EXISTS {self.database} ENGINE = Atomic")
        db_info = self.client.query(
            "SELECT engine FROM system.databases WHERE name = %(database)s",
            parameters={"database": self.database},
        ).result_rows
        if not db_info or db_info[0][0] != "Atomic":
            raise RuntimeError(
                f"ClickHouse database {self.database!r} must use Atomic engine "
                "for atomic snapshot table swaps"
            )
        self._create_tables(self.pairs_table, self.errors_table)
        self._create_tables(pairs_stage, errors_stage)

        try:
            pairs_count = self._fill_table(duckdb_connection, "tsd_pairs_mart", pairs_stage, PAIR_COLUMNS)
            errors_count = self._fill_table(duckdb_connection, "tsd_errors", errors_stage, ERROR_COLUMNS)

            # RENAME TABLE is one metadata operation: readers see either the
            # old pair of tables or the new pair, never a half-published set.
            self.client.command(
                f"RENAME TABLE "
                f"{self.database}.{self.pairs_table} TO {self.database}.{pairs_old}, "
                f"{self.database}.{pairs_stage} TO {self.database}.{self.pairs_table}, "
                f"{self.database}.{self.errors_table} TO {self.database}.{errors_old}, "
                f"{self.database}.{errors_stage} TO {self.database}.{self.errors_table}"
            )
            self.client.command(
                f"DROP TABLE {self.database}.{pairs_old}, {self.database}.{errors_old}"
            )
            return {"pairs": pairs_count, "errors": errors_count}
        except Exception:
            self.client.command(f"DROP TABLE IF EXISTS {self.database}.{pairs_stage}")
            self.client.command(f"DROP TABLE IF EXISTS {self.database}.{errors_stage}")
            raise
