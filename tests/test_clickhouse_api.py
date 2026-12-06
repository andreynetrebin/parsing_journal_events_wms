import asyncio
import json
import unittest
from unittest.mock import patch

import api


class FakeClickHouseReader:
    instances = []

    def __init__(self):
        self.pairs = "log_1c.jr_events_wms_pairs_test"
        self.errors = "log_1c.jr_events_wms_errors_test"
        self.sql = None
        self.parameters = None
        self.__class__.instances.append(self)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def iter_row_blocks(self, sql, parameters=None):
        self.sql = sql
        self.parameters = dict(parameters or {})
        yield [
            (
                123, "GetData", "D1", "Terminal 1", "action-a",
                "2026-12-01 10:00:00", "2026-12-01 10:00:00.100",
                100, 100, "ok", "user-a", "session-a", 7,
                "request.xml", "response.xml", '{"q":"needle"}',
                '{"result":true}',
            )
        ]


async def response_bytes(response):
    chunks = []
    async for chunk in response.body_iterator:
        chunks.append(chunk.encode("utf-8") if isinstance(chunk, str) else chunk)
    return b"".join(chunks)


class ClickHouseExportTests(unittest.TestCase):
    def setUp(self):
        FakeClickHouseReader.instances.clear()

    def test_export_csv_streams_clickhouse_rows_and_applies_filters(self):
        with (
            patch.object(api, "clickhouse_read_enabled", return_value=True),
            patch.object(api, "ClickHouseReader", FakeClickHouseReader),
        ):
            response = api.export_csv(
                method=["GetData"],
                device=["D1"],
                action=["action-a"],
                pair_status="ok",
                min_ms=50,
            )
            body = asyncio.run(response_bytes(response)).decode("utf-8")

        self.assertIn("request_id;method;device", body)
        self.assertIn("123;GetData;D1", body)
        reader = FakeClickHouseReader.instances[-1]
        self.assertIn("FROM log_1c.jr_events_wms_pairs_test", reader.sql)
        self.assertEqual(
            reader.parameters,
            {
                "methods": ["GetData"],
                "devices": ["D1"],
                "actions": ["action-a"],
                "pair_status": "ok",
                "min_ms": 50,
            },
        )

    def test_export_streams_csv_jsonl_and_json_from_clickhouse(self):
        for output_format in ("csv", "jsonl", "json"):
            with self.subTest(format=output_format):
                FakeClickHouseReader.instances.clear()
                with (
                    patch.object(api, "clickhouse_read_enabled", return_value=True),
                    patch.object(api, "ClickHouseReader", FakeClickHouseReader),
                ):
                    response = api.export_data(
                        format=output_format,
                        method=["GetData"],
                        device=["D1"],
                        action=["action-a"],
                        pair_status="ok",
                        min_ms=50,
                        start_date="2026-12-01",
                        end_date="2026-12-01",
                        limit=10,
                        body_search="needle",
                        request_id=0,
                    )
                    payload = asyncio.run(response_bytes(response))

                reader = FakeClickHouseReader.instances[-1]
                self.assertIn("FROM log_1c.jr_events_wms_pairs_test", reader.sql)
                self.assertEqual(reader.parameters["request_id"], 0)
                self.assertEqual(reader.parameters["body_search"], "needle")
                self.assertEqual(reader.parameters["start_date"], "2026-12-01 00:00:00")
                self.assertEqual(reader.parameters["end_date"], "2026-12-01 23:59:59")

                if output_format == "csv":
                    self.assertTrue(payload.startswith(b"\xef\xbb\xbf"))
                    self.assertIn(b"123;GetData;D1", payload)
                elif output_format == "jsonl":
                    record = json.loads(payload.decode("utf-8"))
                    self.assertEqual(record["request_id"], 123)
                    self.assertEqual(record["method"], "GetData")
                else:
                    records = json.loads(payload.decode("utf-8"))
                    self.assertEqual(len(records), 1)
                    self.assertEqual(records[0]["request_id"], 123)


if __name__ == "__main__":
    unittest.main()
