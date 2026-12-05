# ClickHouse mart (feature/clickhouse-mart)

## Architecture

DuckDB remains the source of truth and continues to ingest XML, build
`tsd_pairs_mart`, and build `tsd_errors`. ClickHouse receives only these
analytical marts. The API is intentionally left on DuckDB in this first
implementation step.

The publisher currently uses a **full shadow snapshot**:
1. Read both DuckDB marts in bounded batches.
2. Fill new ClickHouse shadow tables.
3. Atomically rename the pair of live tables to the completed snapshot.
4. Drop the previous snapshot.

If upload fails before the rename, the previous ClickHouse snapshot remains
available. A subsequent rebuild attempt retries publication even when the
DuckDB incremental rebuild reports that there is no new data. This avoids
using `rebuild_log.rebuild_ts` as a fragile synchronization watermark.

This is a bootstrap/reliability stage, not the final hourly incremental
strategy. A durable change log/outbox is still required before switching to
incremental publication. In particular, changed/deleted request IDs and
changed error source files must be captured before the DuckDB mart rebuild
removes their previous rows.

## Configuration

Install dependencies:

```bash
pip install -r requirements.txt
```

Configure the following environment variables in the service environment:

| Variable | Default | Description |
|---|---|---|
| `TSD_CLICKHOUSE_ENABLED` | `0` | Set to `1` to publish after each mart rebuild |
| `TSD_CLICKHOUSE_HOST` | `localhost` | ClickHouse HTTP host |
| `TSD_CLICKHOUSE_PORT` | `8123` | ClickHouse HTTP port |
| `TSD_CLICKHOUSE_USER` | `default` | ClickHouse user |
| `TSD_CLICKHOUSE_PASSWORD` | empty | ClickHouse password |
| `TSD_CLICKHOUSE_DATABASE` | `wms` | Database for mart tables |
| `TSD_CLICKHOUSE_PAIRS_TABLE` | `wms_pairs` | Pairs table name |
| `TSD_CLICKHOUSE_ERRORS_TABLE` | `wms_errors` | Errors table name |
| `TSD_CLICKHOUSE_BATCH_SIZE` | `5000` | Rows per insert batch |
| `TSD_CLICKHOUSE_SECURE` | `0` | Use HTTPS when set to `1` |
| `TSD_CLICKHOUSE_CONNECT_TIMEOUT` | `10` | Connection timeout, seconds |
| `TSD_CLICKHOUSE_SEND_RECEIVE_TIMEOUT` | `300` | Query/insert timeout, seconds |

The client connects through the `default` database and creates the configured
mart database if it does not exist. The ClickHouse user therefore needs
permission to create the database and tables, insert rows, rename tables, and
drop the previous snapshot.

## First publication

Do not enable this on production until connectivity, permissions, and capacity
have been checked against a test ClickHouse database. With configuration set,
run the existing rebuild command:

```bash
python main.py rebuild-mart
```

The command publishes both tables after the DuckDB rebuild. To retry a failed
publication without waiting for new XML data, run the same command again.

## Current limitations / next implementation steps

- API reads still use DuckDB; no production traffic is switched to ClickHouse.
- Publication currently reloads the full marts. This is safe for initial
  validation but should be replaced by an outbox/change-log for hourly runs.
- The API SQL uses DuckDB-specific constructs. Porting must preserve response
  shapes, filters, date handling, JSON body search, and streaming exports.
- Retention semantics need an explicit decision: current full DuckDB rebuilds
  apply the 14-day raw retention, and this snapshot mirrors the resulting mart.
