"""Publish DuckDB WMS marts to ClickHouse using snapshots and outbox deltas.

DuckDB remains the source of truth. ClickHouse has an independent sync
checkpoint; the DuckDB rebuild timestamp is never used as a watermark.
"""
from __future__ import annotations

import os
import re
import uuid
from datetime import datetime
from typing import Any

import clickhouse_connect
from dotenv import load_dotenv

# Also load .env when the publisher is imported independently.
load_dotenv()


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
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value or ""):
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
    """Publishes initial snapshots and idempotent partition-level updates."""

    def __init__(self) -> None:
        self.database = _ident(os.getenv("TSD_CLICKHOUSE_DATABASE", "log_1c"))
        self.pairs_table = _ident(os.getenv("TSD_CLICKHOUSE_PAIRS_TABLE", "jr_events_wms_pairs"))
        self.errors_table = _ident(os.getenv("TSD_CLICKHOUSE_ERRORS_TABLE", "jr_events_wms_errors"))
        self.sync_state_table = _ident(os.getenv("TSD_CLICKHOUSE_SYNC_STATE_TABLE", "jr_events_wms_sync_state"))
        if len({self.pairs_table, self.errors_table, self.sync_state_table}) != 3:
            raise ValueError("ClickHouse mart table names must be distinct")
        self.batch_size = max(100, int(os.getenv("TSD_CLICKHOUSE_BATCH_SIZE", "5000")))
        self.client = clickhouse_connect.get_client(
            host=os.getenv("TSD_CLICKHOUSE_HOST", "localhost"),
            port=int(os.getenv("TSD_CLICKHOUSE_PORT", "8123")),
            username=os.getenv("TSD_CLICKHOUSE_USER", "default"),
            password=os.getenv("TSD_CLICKHOUSE_PASSWORD", ""),
            database=os.getenv("TSD_CLICKHOUSE_CLIENT_DATABASE", self.database),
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
                row_id UUID DEFAULT generateUUIDv4(),
                method Nullable(String),
                device Nullable(String),
                terminal LowCardinality(Nullable(String)),
                request_ts Nullable(DateTime64(6)),
                response_ts Nullable(DateTime64(6)),
                processing_ms Nullable(Int32),
                elapsed_ms Nullable(Int32),
                pair_status LowCardinality(Nullable(String)),
                user_name LowCardinality(Nullable(String)),
                session_id LowCardinality(Nullable(String)),
                connection_id LowCardinality(Nullable(String)),
                request_file Nullable(String),
                response_file Nullable(String),
                request_body_json Nullable(String),
                response_body_json Nullable(String),
                action Nullable(String)
            )
            ENGINE = MergeTree
            PARTITION BY toYYYYMMDD(ifNull(request_ts, toDateTime64('1970-01-01 00:00:00', 6)))
            ORDER BY (ifNull(request_ts, toDateTime64('1970-01-01 00:00:00', 6)), ifNull(method, ''), ifNull(device, ''), ifNull(action, ''), ifNull(request_id, 0))
            TTL toDateTime(ifNull(request_ts, toDateTime64('1970-01-01 00:00:00', 6))) + toIntervalDay(14) SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1
        """)
        self.client.command(f"""
            CREATE TABLE IF NOT EXISTS {self.database}.{errors} (
                event_ts Nullable(DateTime64(6)),
                method Nullable(String),
                device Nullable(String),
                terminal LowCardinality(Nullable(String)),
                user_name LowCardinality(Nullable(String)),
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

    def _ensure_sync_state(self) -> None:
        self.client.command(f"""
            CREATE TABLE IF NOT EXISTS {self.database}.{self.sync_state_table} (
                id UInt8,
                sync_seq UInt64,
                last_change_id UInt64,
                synced_at DateTime64(6)
            )
            ENGINE = MergeTree
            ORDER BY (id, sync_seq)
        """)
        has_sync_seq = self.client.query(
            """SELECT count() FROM system.columns
               WHERE database = {database:String}
                 AND table = {table:String}
                 AND name = 'sync_seq'""",
            parameters={"database": self.database, "table": self.sync_state_table},
        ).result_rows[0][0]
        if not has_sync_seq:
            # Upgrade a checkpoint table created by the first snapshot-only
            # iteration. Its old checkpoints were monotonically increasing.
            self.client.command(
                f"ALTER TABLE {self.database}.{self.sync_state_table} "
                "ADD COLUMN sync_seq UInt64 DEFAULT last_change_id"
            )

    def _get_sync_checkpoint(self) -> int | None:
        row = self.client.query(
            f"SELECT argMax(last_change_id, sync_seq), count() FROM {self.database}.{self.sync_state_table} WHERE id = 1"
        ).result_rows[0]
        return int(row[0]) if row[1] else None

    def _save_sync_checkpoint(self, change_id: int) -> None:
        sync_seq = self.client.query(
            f"SELECT coalesce(max(sync_seq), 0) + 1 FROM {self.database}.{self.sync_state_table} WHERE id = 1"
        ).result_rows[0][0]
        self.client.insert(
            f"{self.database}.{self.sync_state_table}",
            [(1, int(sync_seq), change_id, datetime.now())],
            column_names=["id", "sync_seq", "last_change_id", "synced_at"],
        )

    @staticmethod
    def _json_array(value: Any) -> list:
        if value is None:
            return []
        if isinstance(value, str):
            import json
            return json.loads(value)
        return list(value)

    def _changed_outbox(self, raw_connection, checkpoint: int, through_change_id: int) -> tuple[int, list[int], list[str]]:
        rows = raw_connection.execute("""
            SELECT change_id, file_name, old_request_ids, new_request_ids,
                   old_has_errors, new_has_errors
            FROM ingest_changes
            WHERE change_id > ? AND change_id <= ?
            ORDER BY change_id
        """, [checkpoint, through_change_id]).fetchall()
        max_id = checkpoint
        request_ids: set[int] = set()
        error_files: set[str] = set()
        for change_id, file_name, old_ids, new_ids, old_errors, new_errors in rows:
            max_id = max(max_id, int(change_id))
            request_ids.update(int(value) for value in self._json_array(old_ids))
            request_ids.update(int(value) for value in self._json_array(new_ids))
            if old_errors or new_errors:
                error_files.add(str(file_name))
        return max_id, sorted(request_ids), sorted(error_files)

    def _partition_ids_for_pairs(self, mart_connection, request_ids: list[int]) -> set[str]:
        if not request_ids:
            return set()
        placeholders = ", ".join(["?"] * len(request_ids))
        rows = mart_connection.execute(
            f"""SELECT DISTINCT strftime(
                    COALESCE(request_ts, TIMESTAMP '1970-01-01 00:00:00'), '%Y%m%d'
                )
                FROM tsd_pairs_mart
                WHERE request_id IN ({placeholders})""",
            request_ids,
        ).fetchall()
        return {str(row[0]) for row in rows if row[0]}

    def _replace_pair_partitions(
        self, mart_connection, request_ids: list[int], partitions: set[str]
    ) -> None:
        if not partitions:
            return

        if not request_ids:
            raise ValueError("Partitions provided without request IDs")

        ids_stage = _ident(
            f"{self.pairs_table}_ids_{uuid.uuid4().hex[:12]}"
        )

        self.client.command(
            f"""CREATE TABLE {self.database}.{ids_stage}
                (request_id Int64)
                ENGINE = Memory"""
        )

        try:
            # Загружаем идентификаторы в ClickHouse небольшими пакетами.
            for offset in range(0, len(request_ids), 5000):
                batch = request_ids[offset:offset + 5000]
                self.client.insert(
                    f"{self.database}.{ids_stage}",
                    [(int(value),) for value in batch],
                    column_names=["request_id"],
                )

            for month in sorted(partitions):
                if not re.fullmatch(r"\d{8}", month):
                    raise ValueError(f"Invalid pair partition: {month!r}")

                stage = _ident(
                    f"{self.pairs_table}_delta_{uuid.uuid4().hex[:12]}"
                )

                try:
                    self.client.command(
                        f"""CREATE TABLE {self.database}.{stage}
                            AS {self.database}.{self.pairs_table}"""
                    )

                    # Сохраняем старые записи, кроме изменяемых request_id.
                    self.client.command(
                        f"""INSERT INTO {self.database}.{stage}
                            SELECT *
                            FROM {self.database}.{self.pairs_table}
                            WHERE toYYYYMMDD(
                                ifNull(
                                    request_ts,
                                    toDateTime64('1970-01-01 00:00:00', 6)
                                )
                            ) = {int(month)}
                            AND (
                                request_id IS NULL
                                OR request_id NOT IN (
                                    SELECT request_id
                                    FROM {self.database}.{ids_stage}
                                )
                            )"""
                    )

                    # Добавляем актуальные записи из DuckDB пакетами.
                    for offset in range(0, len(request_ids), 500):
                        ids_batch = request_ids[offset:offset + 500]
                        placeholders = ", ".join(
                            ["?"] * len(ids_batch)
                        )

                        cursor = mart_connection.execute(
                            f"""SELECT {", ".join(PAIR_COLUMNS)}
                                FROM tsd_pairs_mart
                                WHERE request_id IN ({placeholders})
                                  AND strftime(
                                      COALESCE(
                                          request_ts,
                                          TIMESTAMP '1970-01-01 00:00:00'
                                      ),
                                      '%Y%m%d'
                                  ) = ?""",
                            [*ids_batch, month],
                        )

                        while True:
                            rows = cursor.fetchmany(self.batch_size)
                            if not rows:
                                break

                            self.client.insert(
                                f"{self.database}.{stage}",
                                [
                                    self._normalize_pair(row)
                                    for row in rows
                                ],
                                column_names=list(PAIR_COLUMNS),
                            )

                    count = self.client.query(
                        f"""SELECT count()
                            FROM {self.database}.{stage}
                            WHERE toYYYYMMDD(
                                ifNull(
                                    request_ts,
                                    toDateTime64('1970-01-01 00:00:00', 6)
                                )
                            ) = {int(month)}"""
                    ).result_rows[0][0]

                    if count:
                        self.client.command(
                            f"ALTER TABLE {self.database}.{self.pairs_table} "
                            f"REPLACE PARTITION '{month}' "
                            f"FROM {self.database}.{stage}"
                        )
                    else:
                        self.client.command(
                            f"ALTER TABLE {self.database}.{self.pairs_table} "
                            f"DROP PARTITION '{month}'"
                        )

                finally:
                    self.client.command(
                        f"DROP TABLE IF EXISTS {self.database}.{stage}"
                    )

        finally:
            self.client.command(
                f"DROP TABLE IF EXISTS {self.database}.{ids_stage}"
            )


    def _replace_error_partitions(
        self, mart_connection, error_files: list[str]
    ) -> None:
        if not error_files:
            return
        placeholders = ", ".join(["?"] * len(error_files))
        old_partitions = self.client.query(
            f"""SELECT DISTINCT toYYYYMM(ifNull(event_ts, toDateTime64('1970-01-01 00:00:00', 6)))
                FROM {self.database}.{self.errors_table}
                WHERE source_file IN {{files:Array(String)}}""",
            parameters={"files": error_files},
        ).result_rows
        new_partitions = mart_connection.execute(
            f"""SELECT DISTINCT strftime(
                    COALESCE(event_ts, TIMESTAMP '1970-01-01 00:00:00'), '%Y%m'
                )
                FROM tsd_errors WHERE source_file IN ({placeholders})""",
            error_files,
        ).fetchall()
        partitions = {str(row[0]) for row in old_partitions}
        partitions.update(str(row[0]) for row in new_partitions if row[0])

        for month in sorted(partitions):
            if not re.fullmatch(r"\d{6}", month):
                raise ValueError(f"Invalid error partition: {month!r}")
            stage = _ident(f"{self.errors_table}_delta_{uuid.uuid4().hex[:12]}")
            try:
                self.client.command(f"CREATE TABLE {self.database}.{stage} AS {self.database}.{self.errors_table}")
                self.client.command(
                    f"""INSERT INTO {self.database}.{stage}
                        SELECT * FROM {self.database}.{self.errors_table}
                        WHERE toYYYYMM(ifNull(event_ts, toDateTime64('1970-01-01 00:00:00', 6))) = {int(month)}
                          AND source_file NOT IN {{files:Array(String)}}""",
                    parameters={"files": error_files},
                )
                cursor = mart_connection.execute(
                    f"""SELECT {", ".join(ERROR_COLUMNS)}
                        FROM tsd_errors
                        WHERE source_file IN ({placeholders})
                          AND strftime(COALESCE(event_ts, TIMESTAMP '1970-01-01 00:00:00'), '%Y%m') = ?""",
                    [*error_files, month],
                )
                while True:
                    batch = cursor.fetchmany(self.batch_size)
                    if not batch:
                        break
                    self.client.insert(
                        f"{self.database}.{stage}",
                        batch,
                        column_names=list(ERROR_COLUMNS),
                    )

                count = self.client.query(
                    f"""SELECT count() FROM {self.database}.{stage}
                        WHERE toYYYYMM(ifNull(event_ts, toDateTime64('1970-01-01 00:00:00', 6))) = {int(month)}"""
                ).result_rows[0][0]
                if count:
                    self.client.command(
                        f"ALTER TABLE {self.database}.{self.errors_table} "
                        f"REPLACE PARTITION '{month}' FROM {self.database}.{stage}"
                    )
                else:
                    self.client.command(
                        f"ALTER TABLE {self.database}.{self.errors_table} DROP PARTITION '{month}'"
                    )
            finally:
                self.client.command(f"DROP TABLE IF EXISTS {self.database}.{stage}")

    def publish(self, mart_connection, raw_connection, force_snapshot: bool = False) -> dict[str, Any]:
        """Initial full snapshot, then idempotent partition-level incremental sync."""
        self.client.command(f"CREATE DATABASE IF NOT EXISTS {self.database} ENGINE = Atomic")
        db_info = self.client.query(
            "SELECT engine FROM system.databases WHERE name = {database:String}",
            parameters={"database": self.database},
        ).result_rows
        if not db_info or db_info[0][0] != "Atomic":
            raise RuntimeError(f"ClickHouse database {self.database!r} must use Atomic engine")

        self._ensure_sync_state()
        checkpoint = self._get_sync_checkpoint()
        mart_checkpoint = mart_connection.execute(
            "SELECT last_change_id FROM mart_sync_state WHERE id = 1"
        ).fetchone()
        if mart_checkpoint is None:
            raise RuntimeError("DuckDB mart_sync_state is missing; run a full mart rebuild")
        mart_checkpoint = int(mart_checkpoint[0])

        if checkpoint is None or force_snapshot or mart_checkpoint < checkpoint:
            counts = self.publish_snapshot(mart_connection)
            self._save_sync_checkpoint(mart_checkpoint)
            return {
                "mode": "snapshot", **counts,
                "last_change_id": mart_checkpoint,
                "reason": "forced full rebuild" if force_snapshot else "initial or restored mart",
            }

        max_change_id, request_ids, error_files = self._changed_outbox(
            raw_connection, checkpoint, mart_checkpoint
        )
        if max_change_id <= checkpoint:
            return {"mode": "incremental", "skipped": True, "last_change_id": checkpoint}

        pair_partitions = self._partition_ids_for_pairs(mart_connection, request_ids)
        if request_ids:
            query = f"""SELECT DISTINCT toYYYYMMDD(ifNull(request_ts, toDateTime64('1970-01-01 00:00:00', 6)))
                        FROM {self.database}.{self.pairs_table}
                        WHERE request_id IN {{ids:Array(Int64)}}"""

            for offset in range(0, len(request_ids), 200):
                ids_batch = request_ids[offset:offset + 200]

                old_partitions = self.client.query(
                    query,
                    parameters={"ids": ids_batch},
                ).result_rows

                pair_partitions.update(
                    str(row[0]) for row in old_partitions
                )

        self._replace_pair_partitions(mart_connection, request_ids, pair_partitions)
        self._replace_error_partitions(mart_connection, error_files)
        self._save_sync_checkpoint(max_change_id)
        return {
            "mode": "incremental",
            "request_ids": len(request_ids),
            "error_files": len(error_files),
            "pair_partitions": len(pair_partitions),
            "last_change_id": max_change_id,
        }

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
            "SELECT engine FROM system.databases WHERE name = {database:String}",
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
