# Warehouse Analytics MCP Server

> A Model Context Protocol server that gives AI assistants access to a PostgreSQL analytics warehouse. It exposes tools to query revenue, user growth, and product adoption, check metric freshness, and generate dashboard code.

[![Python](https://img.shields.io/badge/Python-3.13-3776AB?logo=python&logoColor=white)](https://python.org)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-18-4169E1?logo=postgresql&logoColor=white)](https://postgresql.org)
[![dbt](https://img.shields.io/badge/dbt-incremental-FF694B?logo=dbt&logoColor=white)](https://getdbt.com)
[![MCP](https://img.shields.io/badge/Protocol-MCP_2.x-8B5CF6)](https://modelcontextprotocol.io)

---

## Demo

![Analytics MCP Server Demo](demo.gif)

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        AI Coding Tools                          │
│         Cursor · Windsurf · Zed · any MCP-compatible tool       │
└───────────────────────────┬─────────────────────────────────────┘
                            │  Model Context Protocol (stdio)
                            │
┌───────────────────────────▼─────────────────────────────────────┐
│                  warehouse-analytics-mcp-server                 │
│                      server.py                                  │
│                                                                 │
│  ┌─────────────────┐  ┌──────────────────┐  ┌───────────────┐  │
│  │  query_metric   │  │ get_dashboard_   │  │  run_dbt_     │  │
│  │                 │  │ data             │  │  model        │  │
│  └─────────────────┘  └──────────────────┘  └───────────────┘  │
│  ┌─────────────────┐  ┌──────────────────┐                     │
│  │ generate_       │  │ list_available_  │                     │
│  │ dashboard_code  │  │ metrics          │                     │
│  └─────────────────┘  └──────────────────┘                     │
└───────────────────────────┬─────────────────────────────────────┘
                            │  asyncpg
                            │
┌───────────────────────────▼─────────────────────────────────────┐
│                        PostgreSQL                               │
│                                                                 │
│   raw schema                    analytics schema (dbt marts)    │
│   ├── users                     ├── daily_revenue               │
│   ├── orders          ──dbt──►  ├── user_metrics                │
│   ├── events                    └── product_metrics             │
│   └── feature_usage                                             │
└─────────────────────────────────────────────────────────────────┘
                            │
              Airflow DAG — nightly 02:00 UTC
         stg models → mart models → tests → validation
```

**Stack mirrors data teams at Irish MNCs** (Stripe, HubSpot, Workday Dublin):
`Python 3.13` · `PostgreSQL 18` · `dbt` · `Apache Airflow` · `Apache Kafka` · `MCP 2.x` · `asyncpg`

---

## What it does

An AI tool connected to this server can:

- **Query any KPI** — *"show me weekly revenue for the last 90 days"*
- **Pull dashboard data** — *"give me the executive summary for this month"*
- **Generate runnable code** — *"write me a Plotly chart for MRR"* → returns working Python
- **Trigger dbt refreshes** — *"run the mart_revenue model"* → executes incremental SQL
- **Inspect data freshness** — *"what metrics are available and when were they last updated?"*

---

## Quick Start

### Prerequisites
- Python 3.11+
- PostgreSQL running locally
- A MCP-compatible AI tool (Cursor, Windsurf, Zed, etc.)

### Setup

```bash
git clone https://github.com/mounimRhouli/warehouse-analytics-mcp-server.git
cd warehouse-analytics-mcp-server
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
createdb analytics_mcp
psql analytics_mcp -f sql/01_schema.sql
psql analytics_mcp -f sql/02_seed.sql   # seeds 90 days of realistic data
```

### Run the tests

```bash
python tests/test_server.py
```

### Register with your AI tool

Add to your MCP client config (e.g. `~/.cursor/mcp.json`):

```json
{
  "mcpServers": {
    "warehouse-analytics-mcp-server": {
      "command": "/path/to/warehouse-analytics-mcp-server/.venv/bin/python",
      "args": ["/path/to/warehouse-analytics-mcp-server/server.py"],
      "env": {
        "DATABASE_URL": "postgresql://localhost:5432/analytics_mcp"
      }
    }
  }
}
```

---

## MCP Tools

| Tool | Description |
|---|---|
| `query_metric` | Query a KPI by name with date range + granularity |
| `get_dashboard_data` | Structured JSON payload for 4 dashboard types |
| `generate_dashboard_code` | Auto-generate Plotly / SQL / HTML code from live data |
| `run_dbt_model` | Trigger incremental dbt model refresh |
| `list_available_metrics` | Discover metrics + data freshness |

### Available metrics
`daily_revenue` · `mrr` · `new_users` · `active_users` · `churn_rate` · `refund_rate` · `feature_adoption`

### Dashboard types
`revenue_overview` · `user_growth` · `product_adoption` · `executive_summary`

---

## Real-Time Event Ingestion (Kafka)

```
kafka_producer.py  ──►  Kafka topic: analytics.events  ──►  kafka_consumer.py
  (synthetic events)                                           │
  page_view · click                                           asyncpg INSERT
  purchase · feature_use                                       │
                                                         raw.events (PostgreSQL)
                                                               │
                                                          dbt mart models
                                                         (nightly refresh)
```

### Start Kafka (Docker)

```bash
docker run -d --name kafka -p 9092:9092 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092 \
  -e KAFKA_ZOOKEEPER_CONNECT="" \
  -e KAFKA_PROCESS_ROLES=broker \
  -e KAFKA_NODE_ID=1 \
  apache/kafka:3.7.0
```

### Run the pipeline

```bash
# Terminal 1 — consume events → PostgreSQL
python kafka_consumer.py

# Terminal 2 — produce synthetic events
python kafka_producer.py --count 200 --delay 0.1
```

The consumer writes events to `raw.events` in real time. The dbt nightly run then aggregates them into the analytics marts, which the MCP tools query.

---

## Data Pipeline

```
raw.orders          ──► stg_orders (view)  ──► mart_revenue  (incremental)
raw.users           ──► stg_users  (view)  ──► mart_users    (incremental)
raw.feature_usage   ────────────────────── ► mart_product   (incremental)
                                                    │
                               Airflow DAG orchestrates nightly at 02:00 UTC
```

The dbt models use **incremental strategy** — only new rows are processed on each run, mirroring production patterns at scale.

---

## Project Structure

```
warehouse-analytics-mcp-server/
├── server.py                      # MCP server — all 5 tool handlers
├── requirements.txt
├── .env.example
├── sql/
│   ├── 01_schema.sql              # raw + analytics schemas
│   └── 02_seed.sql                # 90 days of realistic SaaS data
├── dbt/
│   ├── dbt_project.yml
│   └── models/
│       ├── staging/
│       │   ├── stg_users.sql
│       │   └── stg_orders.sql
│       └── marts/
│           ├── mart_revenue.sql   # incremental
│           └── mart_users.sql     # incremental
├── airflow/
│   └── dags/
│       └── analytics_pipeline.py  # nightly Airflow DAG
├── scripts/
│   └── setup.sh
└── tests/
    └── test_server.py             # 15 database-backed smoke checks
```

---

## Design Decisions

| Decision | Choice | Rationale |
|---|---|---|
| Transport | stdio | MCP standard for local tools; zero network overhead |
| DB driver | asyncpg | Fastest async PostgreSQL driver; production-grade at scale |
| Transform layer | dbt incremental | Industry standard — 42% of DE job postings in 2025 |
| Orchestration | Airflow DAG | Most common scheduler at MNCs — 48% of DE roles require it |
| Schema split | raw / analytics | Medallion architecture pattern used at Stripe, HubSpot |
| Protocol | MCP 2.x | Latest spec; compatible with Cursor, Windsurf, Zed and others |
| Event stream | Kafka | Industry-standard message broker; decouples ingestion from storage |

---

## Maintainer and project origin

**mounimRhouli** maintains this repository. The initial import comes from Arjun Krishna Krishnakumar’s Analytics MCP Server, including the demo above. [Original project](https://github.com/arjjunck/analytics-mcp-server/tree/4d2854b75935a3b48fec605b84bc9f28cfa68054)

The original README identifies the license as MIT. The imported revision contains no separate license file.
