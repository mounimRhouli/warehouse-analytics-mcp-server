"""Read-only stdio MCP service for the published warehouse."""

import asyncio
import logging
import os
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import date, timedelta
from decimal import Decimal
from typing import Annotated, Any, Literal

import asyncpg
from dotenv import load_dotenv
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import BaseModel, Field

from warehouse.charts import render
from warehouse.metrics import (
    CATALOG,
    Definition,
    Format,
    Grain,
    Metric,
    Provenance,
    Series,
    SourceState,
    series,
    source_health,
    window,
)

load_dotenv()
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper())
log = logging.getLogger("warehouse.analytics")
pool = None
calls = deque()
Days = Annotated[int, Field(ge=1, le=366)]


@asynccontextmanager
async def lifespan(_app):
    global pool
    pool = await asyncpg.create_pool(
        os.environ["DATABASE_URL"],
        min_size=1,
        max_size=5,
        timeout=10,
        command_timeout=10,
        server_settings={
            "timezone": "UTC",
            "statement_timeout": "10000",
            "default_transaction_read_only": "on",
            "application_name": "warehouse-mcp",
        },
    )
    try:
        async with pool.acquire(timeout=5) as conn:
            safe = await conn.fetchval("""select pg_has_role(current_user,'warehouse_reader','member')
                and not (rolsuper or rolcreaterole or rolcreatedb or rolbypassrls)
                and not has_schema_privilege(current_user,'raw','usage')
                and not has_schema_privilege(current_user,'analytics','create')
                and not exists (select from pg_tables where schemaname='analytics' and
                  has_table_privilege(current_user,format('%I.%I',schemaname,tablename),'INSERT,UPDATE,DELETE,TRUNCATE'))
                from pg_roles where rolname=current_user""")
            if not safe:
                raise RuntimeError("MCP requires a dedicated warehouse_reader login")
        calls.clear()
        yield {}
    finally:
        try:
            await asyncio.wait_for(pool.close(), timeout=10)
        finally:
            pool = None


READ_ONLY = ToolAnnotations(
    read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=False
)
app = MCPServer("warehouse-analytics-mcp-server", version="0.1.0", lifespan=lifespan)


@asynccontextmanager
async def reading(tool):
    start = time.monotonic()
    while calls and calls[0] <= start - 60:
        calls.popleft()
    if len(calls) >= 180:
        raise ToolError("rate_limit: retry after one minute")
    calls.append(start)
    try:
        async with (
            asyncio.timeout(20),
            pool.acquire(timeout=5) as conn,
            conn.transaction(isolation="repeatable_read", readonly=True),
        ):
            yield conn
    except (TimeoutError, asyncpg.QueryCanceledError):
        raise ToolError("query_timeout: narrow the requested window") from None
    except asyncpg.PostgresError as exc:
        log.error("tool=%s sqlstate=%s", tool, exc.sqlstate)
        raise ToolError("warehouse_unavailable: query could not be completed") from None
    finally:
        log.info(
            "tool=%s elapsed_ms=%.1f idle_connections=%s",
            tool,
            (time.monotonic() - start) * 1000,
            pool.get_idle_size(),
        )


class Catalog(BaseModel):
    metrics: list[Definition]
    freshness: dict[str, SourceState]


@app.tool(annotations=READ_ONLY)
async def list_available_metrics() -> Catalog:
    """Discover units, denominators, period aggregation, chart formats and source freshness."""
    async with reading("list_available_metrics") as conn:
        return Catalog(metrics=list(CATALOG.values()), freshness=await source_health(conn))


@app.tool(annotations=READ_ONLY)
async def query_metric(
    metric: Metric,
    start_date: date | None = None,
    end_date: date | None = None,
    granularity: Grain = "daily",
) -> Series:
    """Query one metric over inclusive UTC dates, with coverage and provenance."""
    start, end = window(start_date, end_date)
    async with reading("query_metric") as conn:
        result = await series(conn, metric, start, end, granularity, await source_health(conn))
        log.info("metric=%s rows=%d", metric, result.row_count)
        return result


class ComparisonRow(BaseModel):
    feature_name: str | None
    current: Decimal | None
    prior: Decimal | None
    absolute_change: Decimal | None
    percent_change: Decimal | None


class Comparison(BaseModel):
    metric: Metric
    unit: str
    current_period: Provenance
    prior_period: Provenance
    comparisons: list[ComparisonRow]


@app.tool(annotations=READ_ONLY)
async def compare_periods(metric: Metric, start_date: date, end_date: date) -> Comparison:
    """Compare with the immediately preceding equal-length window. Missing values and undefined percentages are null."""
    start, end = window(start_date, end_date)
    length = (end - start).days + 1
    if start.toordinal() <= length:
        raise ToolError("invalid_window: prior period outside supported dates")
    async with reading("compare_periods") as conn:
        health = await source_health(conn)
        current = await series(conn, metric, start, end, "window", health)
        prior = await series(
            conn,
            metric,
            start - timedelta(days=length),
            start - timedelta(days=1),
            "window",
            health,
        )
        a, b = ({p.feature_name: p.value for p in s.data} for s in (current, prior))
        covered = all(
            s.provenance.coverage_start == s.start_date and s.provenance.coverage_end == s.end_date
            for s in (current, prior)
        )
        rows = []
        for name in sorted(a.keys() | b.keys(), key=lambda k: k or ""):
            x, y = a.get(name), b.get(name)
            diff = x - y if covered and x is not None and y is not None else None
            pct = (
                (100 * diff / abs(y)).quantize(Decimal("0.0001"))
                if diff is not None and y
                else None
            )
            rows.append(
                ComparisonRow(
                    feature_name=name, current=x, prior=y, absolute_change=diff, percent_change=pct
                )
            )
        return Comparison(
            metric=metric,
            unit=CATALOG[metric].unit,
            current_period=current.provenance,
            prior_period=prior.provenance,
            comparisons=rows,
        )


class CodeResult(BaseModel):
    metric: Metric
    format: Format
    code: str
    provenance: Provenance


@app.tool(annotations=READ_ONLY)
async def generate_dashboard_code(
    metric: Metric, output_format: Format = "plotly_python", days: Days = 30
) -> CodeResult:
    """Generate a bounded Plotly, SQL or self-contained HTML chart from the catalog query."""
    start, end = window(None, None, days)
    async with reading("generate_dashboard_code") as conn:
        result = await series(conn, metric, start, end, "daily", await source_health(conn))
        return CodeResult(
            metric=metric,
            format=output_format,
            code=render(result, output_format),
            provenance=result.provenance,
        )


DashboardType = Literal["revenue_overview", "user_growth", "product_adoption", "executive_summary"]
DASHBOARDS = {
    "revenue_overview": ("daily_revenue", "refund_rate"),
    "user_growth": ("new_users", "active_users", "mrr", "churn_rate"),
    "product_adoption": ("feature_adoption",),
    "executive_summary": ("daily_revenue", "new_users", "mrr", "feature_adoption"),
}


class Dashboard(BaseModel):
    dashboard: DashboardType
    period_days: int
    series: dict[str, Series]
    summary: dict[str, Any]
    timeseries: list[dict[str, Any]] | None = None
    features: list[dict[str, Any]] | None = None
    revenue_eur: dict[str, Any] | None = None
    user_metrics: dict[str, Any] | None = None
    top_feature: dict[str, Any] | None = None


@app.tool(annotations=READ_ONLY)
async def get_dashboard_data(dashboard_type: DashboardType, days: Days = 30) -> Dashboard:
    """Return daily series and period-level summaries using the same query plan as query_metric."""
    start, end = window(None, None, days)
    async with reading("get_dashboard_data") as conn:
        health = await source_health(conn)
        daily, summary = {}, {}
        for metric in DASHBOARDS[dashboard_type]:
            daily[metric] = await series(conn, metric, start, end, "daily", health)
            aggregate = await series(conn, metric, start, end, "window", health)
            if metric == "feature_adoption":
                summary[metric] = [
                    p.model_dump(mode="json", exclude_none=True) for p in aggregate.data
                ]
            else:
                summary[metric] = aggregate.data[0].value if aggregate.data else None
        result = Dashboard(
            dashboard=dashboard_type, period_days=days, series=daily, summary=summary
        )
        if "daily_revenue" in daily:
            orders = sum(p.order_count or 0 for p in daily["daily_revenue"].data)
            result.revenue_eur = {"revenue": summary["daily_revenue"], "orders": orders}
            if dashboard_type == "revenue_overview":
                rates = {p.period: p.value for p in daily["refund_rate"].data}
                result.timeseries = [
                    {
                        "report_date": p.period,
                        "total_eur": p.value,
                        "order_count": p.order_count,
                        "avg_order_eur": p.value / p.order_count if p.order_count else None,
                        "refund_rate": rates.get(p.period),
                    }
                    for p in daily["daily_revenue"].data
                ]
                summary.update(
                    total_revenue=summary["daily_revenue"],
                    total_orders=orders,
                    avg_order=summary["daily_revenue"] / orders if orders else None,
                    avg_refund_rate=summary["refund_rate"],
                )
        if "new_users" in daily:
            result.user_metrics = {"new_users": summary["new_users"], "mrr": summary["mrr"]}
            if dashboard_type == "user_growth":
                rows = await conn.fetch(
                    """select report_date,new_users,active_users,churned_users,mrr_eur
                    from analytics.user_metrics where report_date between $1 and $2 order by report_date""",
                    start,
                    end,
                )
                result.timeseries = [dict(row) for row in rows]
                summary.update(
                    total_new=summary["new_users"],
                    latest_mrr=summary["mrr"],
                    total_churned=sum(r["churned_users"] for r in rows),
                    avg_active=sum(r["active_users"] for r in rows) / len(rows) if rows else None,
                )
        if "feature_adoption" in daily:
            result.features = [
                {
                    "feature_name": p["feature_name"],
                    "total_users": p["unique_users"],
                    "total_uses": p["total_uses"],
                    "avg_adoption": p.get("value"),
                }
                for p in summary["feature_adoption"]
            ]
            result.features.sort(key=lambda p: Decimal(p["avg_adoption"] or 0), reverse=True)
            if result.features:
                first = result.features[0]
                result.top_feature = {
                    "feature_name": first["feature_name"],
                    "adoption": first["avg_adoption"],
                }
        result.summary = summary
        return result


class PipelineStatus(BaseModel):
    sources: dict[str, SourceState]
    latest_run: dict[str, Any] | None
    partitions: list[dict[str, Any]]


@app.tool(annotations=READ_ONLY)
async def get_pipeline_status() -> PipelineStatus:
    """Report the latest run, source watermarks and last observed ingestion lag and rejection counts."""
    async with reading("get_pipeline_status") as conn:
        last = await conn.fetchrow(
            "select id,mode,status,started_at,finished_at,window_start from analytics.refresh_runs order by id desc limit 1"
        )
        partitions = await conn.fetch(
            "select * from analytics.ingestion_status order by topic,partition_id limit 1001"
        )
        if len(partitions) > 1000:
            raise ToolError("result_limit: too many ingestion partitions")
        return PipelineStatus(
            sources=await source_health(conn),
            latest_run=dict(last) if last else None,
            partitions=[dict(p) for p in partitions],
        )


def main():
    app.run(transport="stdio")


if __name__ == "__main__":
    main()
