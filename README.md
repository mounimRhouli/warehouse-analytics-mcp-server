# Warehouse Analytics MCP Server

A read-only Model Context Protocol server for SaaS metrics in PostgreSQL. An assistant can ask how revenue changed, which features people used, and how recently the underlying data arrived. Each metric response includes its unit, reporting window, observed coverage and source watermarks.

## Architecture

```text
Raw PostgreSQL users, orders, events, feature usage
                    │
             dbt models and tests       Kafka → consumer → raw.events
                    │
        warehouse-admin refresh (also scheduled by Airflow)
                    │ one PostgreSQL transaction
             published analytics tables
                    │ SELECT via warehouse_reader
              MCP server over stdio
                    │
                 AI client
```

The release targets a trusted, single-warehouse deployment. The MCP process receives a reader login. A separate job publishes reporting data, and an ingestion login writes Kafka records. The server never exposes a refresh or arbitrary SQL execution tool.

## Try it locally

Use Python 3.12 or 3.13, uv, and Docker with Compose. From the repository root, the following Bash commands start a loopback-only development stack. Use a fresh Compose volume for this demo.

```bash
export WAREHOUSE_DEV_PASSWORD="$(python -c 'import secrets; print(secrets.token_hex(24))')"
docker compose up -d --wait
uv sync --locked --all-extras
export WAREHOUSE_ADMIN_URL="postgresql://postgres:${WAREHOUSE_DEV_PASSWORD}@127.0.0.1:55432/analytics_mcp"
uv run --no-sync warehouse-admin migrate
uv run --no-sync warehouse-admin seed
uv run --no-sync warehouse-admin refresh --full-refresh
```

Create a reader login in the running database. Inside psql, enter the password interactively with `\password`. Store credentials in the client environment or your secret manager.

```bash
docker compose exec postgres psql -U postgres -d analytics_mcp
```

```sql
CREATE ROLE analytics_reader LOGIN IN ROLE warehouse_reader;
\password analytics_reader
\q
```

Install the core runtime on the MCP host with `uv sync --locked --no-dev`. Configure the client to launch the installed entry point with an absolute path. On Windows use `.venv/Scripts/warehouse-mcp.exe`. Replace the connection string with your reader login. Passwords with reserved URI characters must be URL-encoded.

```json
{
  "mcpServers": {
    "warehouse-analytics": {
      "command": "/absolute/path/to/.venv/bin/warehouse-mcp",
      "env": {
        "DATABASE_URL": "postgresql://analytics_reader:READER_PASSWORD@127.0.0.1:55432/analytics_mcp"
      }
    }
  }
}
```

## MCP tools

| Tool | Example request | Result |
| --- | --- | --- |
| `list_available_metrics` | “What does churn measure here?” | Seven definitions with units, denominators, aggregation rules, formats and freshness thresholds. |
| `query_metric` | “Show weekly completed revenue for this quarter.” | A daily, weekly or monthly series with provenance. |
| `compare_periods` | “Compare these dates with the preceding period.” | Both equal-length windows, absolute change, percentage change and provisional-data flags. |
| `get_dashboard_data` | “Give me the executive summary for the last 30 days.” | Period aggregates and daily series for revenue, user growth, product adoption or the executive summary. |
| `generate_dashboard_code` | “Generate an HTML chart of feature adoption.” | SQL, Plotly Python, or self-contained HTML for the requested metric. Plotly code requires the `charts` extra. |
| `get_pipeline_status` | “Did the warehouse refresh, and is ingestion caught up?” | Latest run status, source watermarks, observed Kafka partition lag and durable rejection counts. |

The catalog contains `daily_revenue`, `mrr`, `new_users`, `active_users`, `churn_rate`, `refund_rate` and `feature_adoption`. Timestamps use UTC. Dates are inclusive, weeks start on Monday, and currency is EUR. Decimal values in structured metric results use decimal strings. A ratio of `"0.25"` means 25%. A zero denominator yields null.

For example, `query_metric({"metric":"mrr","start_date":"2025-06-01","end_date":"2025-06-30","granularity":"monthly"})` returns the last available MRR snapshot for June. Separate source and refresh timestamps let the client describe gaps. Today’s period is provisional. Requests cover up to 366 days and return up to 2,000 points per series.

## Verification and deployment

```bash
uv sync --locked --all-extras
uv run --no-sync ruff check
uv run --no-sync ruff format --check
export WAREHOUSE_TEST_ADMIN_URL="$WAREHOUSE_ADMIN_URL"
export WAREHOUSE_TEST_KAFKA=127.0.0.1:59092
uv run --no-sync pytest -q -ra
```

The integration suite creates disposable databases and logins on the supplied PostgreSQL instance. Supply both test variables for a full run. CI also exercises the Airflow DAG and a database restore. [Operations and recovery](docs/operations.md) · [Original readiness review](docs/production-readiness.md)

## Project origin

Maintained by **mounimRhouli**. The initial import and original demo come from Arjun Krishna Krishnakumar’s Analytics MCP Server. Its README identifies MIT, but the imported tree includes no standalone license text. [Original project](https://github.com/arjjunck/analytics-mcp-server/tree/4d2854b75935a3b48fec605b84bc9f28cfa68054) · [Original demo](demo.gif)
