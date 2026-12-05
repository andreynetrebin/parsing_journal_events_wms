import json
import tempfile
import unittest
from pathlib import Path

from db import JournalDB, MartDB


class MartOutboxTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        root = Path(self.temp_dir.name)
        self.raw_path = root / "raw.duckdb"
        self.mart_path = root / "mart.duckdb"

        # Opening JournalDB creates the raw schema, including ingest_changes.
        with JournalDB(self.raw_path, read_only=False) as raw:
            raw.con.execute("""
                INSERT INTO tsd_events
                    (source_file, source_row, event_ts, direction, request_id,
                     device, method, processing_ms)
                VALUES
                    ('new.xml', 1, TIMESTAMP '2026-12-01 10:00:00',
                     'request', 101, 'D1', 'GetData', NULL),
                    ('new.xml', 2, TIMESTAMP '2026-12-01 10:00:00.100',
                     'response', 101, 'D1', 'GetData', 100),
                    ('new.xml', 3, TIMESTAMP '2026-12-01 10:01:00',
                     'request', 102, 'D1', 'GetData', NULL),
                    ('new.xml', 4, TIMESTAMP '2026-12-01 10:01:00.200',
                     'response', 102, 'D1', 'GetData', 200)
            """)
            raw.con.execute("""
                INSERT INTO ingest_changes
                    (change_id, file_name, old_request_ids, new_request_ids,
                     old_has_errors, new_has_errors)
                VALUES (1, 'new.xml', ?, ?, TRUE, FALSE)
            """, [json.dumps([101]), json.dumps([101, 102])])

        with MartDB(self.mart_path, read_only=False) as mart:
            mart.con.execute("""
                INSERT INTO tsd_pairs_mart
                    (request_id, method, device, request_ts, pair_status)
                VALUES
                    (101, 'OldMethod', 'D1', TIMESTAMP '2026-11-30 09:00:00', 'no_response'),
                    (999, 'Unchanged', 'D9', TIMESTAMP '2026-11-30 09:00:00', 'ok')
            """)
            mart.con.execute("""
                INSERT INTO tsd_errors
                    (event_ts, method, device, comment_raw, source_file)
                VALUES
                    (TIMESTAMP '2026-11-30 09:00:00', 'OldError', 'D1',
                     'removed on re-import', 'new.xml')
            """)

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_reimport_replaces_old_and_new_request_ids_and_removes_old_errors(self):
        with MartDB(self.mart_path, read_only=False) as mart:
            result = mart.incremental_rebuild_from_raw(self.raw_path)

            self.assertEqual(result["new_pairs"], 2)
            self.assertEqual(
                mart.con.execute(
                    "SELECT request_id, method, pair_status FROM tsd_pairs_mart ORDER BY request_id"
                ).fetchall(),
                [(101, "GetData", "ok"), (102, "GetData", "ok"), (999, "Unchanged", "ok")],
            )
            self.assertEqual(
                mart.con.execute("SELECT count(*) FROM tsd_errors").fetchone()[0],
                0,
            )
            self.assertEqual(
                mart.con.execute(
                    "SELECT last_change_id FROM mart_sync_state WHERE id = 1"
                ).fetchone()[0],
                1,
            )

    def test_raw_retention_cleanup_is_recorded_for_incremental_rebuild(self):
        with JournalDB(self.raw_path, read_only=False) as raw:
            raw.con.execute("""
                INSERT INTO tsd_events
                    (source_file, source_row, event_ts, direction, request_id,
                     device, method, comment_raw)
                VALUES
                    ('expired.xml', 1, CURRENT_TIMESTAMP - INTERVAL '30 days',
                     'request', 777, 'D7', 'OldMethod', NULL),
                    ('expired.xml', 2, CURRENT_TIMESTAMP - INTERVAL '30 days',
                     'error', NULL, 'D7', 'OldError', 'expired error')
            """)
            raw.cleanup_old_events(days=14)

        with MartDB(self.mart_path, read_only=False) as mart:
            mart.con.execute("""
                INSERT INTO tsd_pairs_mart
                    (request_id, method, device, request_ts, pair_status)
                VALUES (777, 'OldMethod', 'D7', CURRENT_TIMESTAMP, 'no_response')
            """)
            mart.con.execute("""
                INSERT INTO tsd_errors
                    (event_ts, method, device, comment_raw, source_file)
                VALUES (CURRENT_TIMESTAMP, 'OldError', 'D7', 'expired error', 'expired.xml')
            """)
            result = mart.incremental_rebuild_from_raw(self.raw_path)
            self.assertGreaterEqual(result["new_pairs"], 1)
            self.assertEqual(
                mart.con.execute("SELECT count(*) FROM tsd_pairs_mart WHERE request_id = 777").fetchone()[0],
                0,
            )
            self.assertEqual(
                mart.con.execute("SELECT count(*) FROM tsd_errors WHERE source_file = 'expired.xml'").fetchone()[0],
                0,
            )

    def test_second_run_is_idempotently_skipped(self):
        with MartDB(self.mart_path, read_only=False) as mart:
            first = mart.incremental_rebuild_from_raw(self.raw_path)
            second = mart.incremental_rebuild_from_raw(self.raw_path)
            self.assertFalse(first.get("skipped", False))
            self.assertTrue(second["skipped"])


if __name__ == "__main__":
    unittest.main()
