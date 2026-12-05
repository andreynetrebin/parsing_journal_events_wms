# ClickHouse mart (feature/clickhouse-mart)

## Architecture

DuckDB remains the source of truth and continues to ingest XML, build
`tsd_pairs_mart`, and build `tsd_errors`. ClickHouse receives only these
analytical marts. The API is intentionally left on DuckDB in this first
implementation step.

The publisher uses a **full shadow snapshot for initial load and full rebuilds**:
1. Read both DuckDB marts in bounded batches.
2. Fill new ClickHouse shadow tables.
3. Atomically rename the pair of live tables to the completed snapshot.
4. Drop the previous snapshot.

If upload fails before the rename, the previous ClickHouse snapshot remains
available. A subsequent rebuild attempt retries any unpublished outbox changes even when
the DuckDB incremental rebuild reports that there is no new data. This avoids
using `rebuild_log.rebuild_ts` as a fragile synchronization watermark.

The raw DuckDB database records imported/replaced source files and retention
deletions in `ingest_changes`. Each outbox row stores the previous and current request-ID
sets plus whether the file contained error events before and after import.
This captures IDs removed by a re-import and error files that become empty.
The DuckDB mart keeps its own `mart_sync_state.last_change_id` checkpoint.
Incremental mart rebuilds process outbox rows in a transaction and advance
that checkpoint in the same transaction as the mart changes.

ClickHouse has a separate `jr_events_wms_sync_state` checkpoint (configurable via `.env`). The first publication
loads a complete shadow snapshot and records the completed DuckDB outbox position.
Subsequent publications:
1. Read outbox changes after the ClickHouse checkpoint, bounded by the
   change ID already applied to the DuckDB mart.
2. Collect affected request IDs and error source files.
3. Rebuild only affected monthly ClickHouse partitions in temporary tables:
   retain unaffected rows, then add the current DuckDB rows for changed IDs or
   files.
4. Replace or drop the affected partitions.
5. Advance the ClickHouse checkpoint only after all partition operations
   succeed.

If a run fails partway through, the checkpoint is not advanced. Retrying is
idempotent: already replaced partitions are rebuilt from current DuckDB data
again. The checkpoint is independent from `mart_sync_state`, so a successful
DuckDB rebuild cannot cause ClickHouse changes to be skipped. Only one
publisher/rebuild process should run at a time; overlapping publishers are
not serialized by this implementation.

## Configuration

Install dependencies:

```bash
pip install -r requirements.txt
```

Copy `.env.example` to `.env` and set the connection values there. `main.py` and the publisher load `.env` automatically. Never commit the real `.env` file. The default destination is the existing `log_1c` database; no database is created unless the configured database is absent.

Configure the following variables:

| Variable | Default | Description |
|---|---|---|
| `TSD_CLICKHOUSE_ENABLED` | `0` | Set to `1` to publish after each mart rebuild |
| `TSD_CLICKHOUSE_HOST` | `localhost` | ClickHouse HTTP host |
| `TSD_CLICKHOUSE_PORT` | `8123` | ClickHouse HTTP port |
| `TSD_CLICKHOUSE_USER` | `default` | ClickHouse user |
| `TSD_CLICKHOUSE_PASSWORD` | empty | ClickHouse password |
| `TSD_CLICKHOUSE_DATABASE` | `log_1c` | Existing ClickHouse database for mart tables |
| `TSD_CLICKHOUSE_PAIRS_TABLE` | `jr_events_wms_pairs` | Pairs table name |
| `TSD_CLICKHOUSE_ERRORS_TABLE` | `jr_events_wms_errors` | Errors table name |
| `TSD_CLICKHOUSE_SYNC_STATE_TABLE` | `jr_events_wms_sync_state` | Publisher checkpoint table name |
| `TSD_CLICKHOUSE_CLIENT_DATABASE` | `log_1c` | Default database for the HTTP client session |
| `TSD_CLICKHOUSE_BATCH_SIZE` | `5000` | Rows per insert batch |
| `TSD_CLICKHOUSE_SECURE` | `0` | Use HTTPS when set to `1` |
| `TSD_CLICKHOUSE_CONNECT_TIMEOUT` | `10` | Connection timeout, seconds |
| `TSD_CLICKHOUSE_SEND_RECEIVE_TIMEOUT` | `300` | Query/insert timeout, seconds |

The client connects through the configured client database. The publisher checks that the target database uses the `Atomic` engine. It creates the configured mart database only if it does not exist. The ClickHouse user therefore needs
permission to create the database and tables, insert rows, rename tables, and
drop the previous snapshot.

## First publication

Do not enable automatic publishing (`TSD_CLICKHOUSE_ENABLED=1`) until connectivity,
permissions, and capacity have been checked. For the first test, copy `.env.example`
to `.env`, enter the ClickHouse connection settings, keep
`TSD_CLICKHOUSE_ENABLED=0`, and run the standalone publisher:

```bash
python scripts/publish_clickhouse_mart.py
```

This command opens both DuckDB files read-only and publishes the already-built
marts; it does not import XML, run cleanup, or rebuild DuckDB. The first run
creates a full snapshot. To deliberately replace the ClickHouse tables with a
fresh snapshot later, use:

```bash
python scripts/publish_clickhouse_mart.py --force-snapshot
```

The publisher writes the configured pairs and errors tables. The first run
creates a full snapshot. Normal incremental rebuilds process only changed
request IDs and error files by rebuilding their affected monthly ClickHouse
partitions. A forced or scheduled full DuckDB rebuild triggers a fresh full
ClickHouse snapshot to keep the two marts aligned. To retry a
failed publication without waiting for new XML data, run the same command
again. The ClickHouse checkpoint is advanced only after all affected
partitions have been replaced successfully.

Run the unit tests from the repository root:

```bash
python -m unittest discover -s tests -v
```

## Current limitations / next implementation steps

- API reads still use DuckDB; no production traffic is switched to ClickHouse.
- Incremental ClickHouse publication rebuilds whole affected monthly
  partitions, not individual rows. This avoids relying on an unstable
  row-level identity for the request/response pairing.
- A batch touching several partitions is applied partition by partition, not
  as one cross-table transaction. The API remains on DuckDB until this behavior
  is validated and a read-consistency strategy is selected.
- The API SQL uses DuckDB-specific constructs. Porting must preserve response
  shapes, filters, date handling, JSON body search, and streaming exports.
- Retention semantics need an explicit decision: current full DuckDB rebuilds
  apply the 14-day raw retention, and this snapshot mirrors the resulting mart.
