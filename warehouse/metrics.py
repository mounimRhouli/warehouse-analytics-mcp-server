"""Shared metric definitions, query plans and freshness contracts."""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Literal

from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel

Metric = Literal[
    "daily_revenue",
    "mrr",
    "new_users",
    "active_users",
    "churn_rate",
    "refund_rate",
    "feature_adoption",
]
Grain = Literal["daily", "weekly", "monthly"]
Format = Literal["plotly_python", "sql_query", "html_chart"]
Quality = Literal["fresh", "stale", "unknown"]
SOURCES = ("users", "orders", "events", "feature_usage")
MAX_DAYS = 366
MAX_ROWS = 2000
FRESH_HOURS = 48


class Definition(BaseModel):
    name: Metric
    unit: str
    definition: str
    denominator: str | None = None
    aggregation: str
    source_model: str
    sources: tuple[str, ...]
    grains: tuple[Grain, ...] = ("daily", "weekly", "monthly")
    chart_formats: tuple[Format, ...] = ("plotly_python", "sql_query", "html_chart")
    timezone: str = "UTC"
    freshness_threshold_hours: int = FRESH_HOURS


def definition(name, unit, meaning, rule, model, sources, denominator=None):
    return Definition(
        name=name,
        unit=unit,
        definition=meaning,
        aggregation=rule,
        source_model=model,
        sources=sources,
        denominator=denominator,
    )


CATALOG = {
    d.name: d
    for d in (
        definition(
            "daily_revenue", "EUR", "Completed order value", "Sum", "daily_revenue", ("orders",)
        ),
        definition(
            "mrr",
            "EUR/month",
            "End-of-day recurring plan value",
            "Last available snapshot",
            "user_metrics",
            ("users",),
        ),
        definition(
            "new_users", "accounts", "Newly registered accounts", "Sum", "user_metrics", ("users",)
        ),
        definition(
            "active_users",
            "accounts",
            "Users with at least one event",
            "Distinct within bucket",
            "activity_days",
            ("events",),
        ),
        definition(
            "churn_rate",
            "fraction",
            "Daily opening accounts that churn",
            "Exposure-weighted daily rate",
            "user_metrics",
            ("users",),
            "Sum of opening account-days",
        ),
        definition(
            "refund_rate",
            "fraction",
            "Refunded orders among all orders",
            "Ratio of summed counts",
            "daily_revenue",
            ("orders",),
            "Orders of all statuses",
        ),
        definition(
            "feature_adoption",
            "fraction",
            "Distinct users of each feature",
            "Distinct per feature within bucket",
            "feature_days",
            ("users", "feature_usage"),
            "Registered accounts at bucket end",
        ),
    )
}


class SourceState(BaseModel):
    data_through: datetime | None
    refreshed_at: datetime | None
    run_id: int | None
    quality: Quality


class Provenance(BaseModel):
    start_date: date
    end_date: date
    coverage_start: date | None
    coverage_end: date | None
    data_through: datetime | None
    last_successful_refresh: datetime | None
    quality: Quality
    partial: bool
    sources: dict[str, SourceState]


class Point(BaseModel):
    period: date
    value: Decimal | None
    feature_name: str | None = None
    unique_users: int | None = None
    total_uses: int | None = None
    order_count: int | None = None


class Series(BaseModel):
    metric: Metric
    unit: str
    granularity: Literal["daily", "weekly", "monthly", "window"]
    start_date: date
    end_date: date
    row_count: int
    data: list[Point]
    provenance: Provenance


def window(start: date | None, end: date | None, days: int = 30):
    today = datetime.now(UTC).date()
    end = end or today
    if start is None:
        if end.toordinal() < days:
            raise ToolError("invalid_window: date outside supported range")
        start = end - timedelta(days=days - 1)
    if start > end or end > today or (end - start).days >= MAX_DAYS:
        raise ToolError("invalid_window: use 1 to 366 inclusive UTC dates through today")
    return start, end


async def source_health(conn):
    rows = await conn.fetch(
        "select source,data_through,refreshed_at,run_id from analytics.source_status"
    )
    now = datetime.now(UTC)
    result = {
        s: SourceState(data_through=None, refreshed_at=None, run_id=None, quality="unknown")
        for s in SOURCES
    }
    for row in rows:
        stamp, built = row["data_through"], row["refreshed_at"]
        quality = "unknown" if stamp is None else "fresh"
        if stamp and (stamp > now or min(stamp, built) < now - timedelta(hours=FRESH_HOURS)):
            quality = "stale"
        result[row["source"]] = SourceState(
            data_through=stamp, refreshed_at=built, run_id=row["run_id"], quality=quality
        )
    return result


def metric_sql(metric, grain):
    spec = CATALOG[metric]
    trunc = {"daily": "day", "weekly": "week", "monthly": "month", "window": None}[grain]

    def bucket(column):
        return f"date_trunc('{trunc}',{column}::timestamp)::date" if trunc else "$1::date"

    if metric in ("active_users", "feature_adoption"):
        calendar_bucket = bucket("report_date")
        fact_bucket = bucket("report_date")
        prefix = f"""with buckets as (
            select {calendar_bucket} as period, (array_agg(registered_accounts order by report_date desc))[1] as eligible
            from analytics.user_metrics where report_date between $1 and $2 group by 1
        )"""
        if metric == "active_users":
            return (
                prefix
                + f""", counts as (
                select {fact_bucket} as period,count(distinct user_id) as n from analytics.activity_days
                where report_date between $1 and $2 group by 1)
                select period,coalesce(n,0)::numeric as value from buckets left join counts using(period) order by period"""
            )
        return (
            prefix
            + f""", counts as (
            select {fact_bucket} as period,feature_name,count(distinct user_id) as unique_users,sum(uses) as total_uses
            from analytics.feature_days where report_date between $1 and $2 group by 1,2)
            select period, feature_name, unique_users, total_uses, round(unique_users::numeric/nullif(eligible,0),6) as value
            from counts join buckets using(period) order by period,feature_name"""
        )
    expr = {
        "daily_revenue": "sum(total_eur) as value, sum(order_count) as order_count",
        "mrr": "(array_agg(mrr_eur order by report_date desc))[1] as value",
        "new_users": "sum(new_users) as value",
        "churn_rate": "round(sum(opening_churned)::numeric/nullif(sum(opening_accounts),0),6) as value",
        "refund_rate": "round(sum(refunded_orders)::numeric/nullif(sum(all_orders),0),6) as value",
    }[metric]
    return f"""select {bucket("report_date")} as period,{expr}
        from analytics.{spec.source_model} where report_date between $1 and $2 group by 1 order by period"""


async def series(conn, metric, start, end, grain, health):
    spec = CATALOG[metric]
    records = await conn.fetch(metric_sql(metric, grain) + f" limit {MAX_ROWS + 1}", start, end)
    if len(records) > MAX_ROWS:
        raise ToolError("result_limit: shorten the date range or select a coarser grain")
    coverage = await conn.fetchrow(
        """select min(report_date),max(report_date) from analytics.user_metrics
                                     where report_date between $1 and $2""",
        start,
        end,
    )
    sources = {s: health[s] for s in spec.sources}
    qualities = {s.quality for s in sources.values()}
    quality = "unknown" if "unknown" in qualities else "stale" if "stale" in qualities else "fresh"
    through = (
        min((s.data_through for s in sources.values()), default=None)
        if all(s.data_through for s in sources.values())
        else None
    )
    built = (
        min((s.refreshed_at for s in sources.values()), default=None)
        if all(s.refreshed_at for s in sources.values())
        else None
    )
    partial = (
        coverage[0] != start
        or coverage[1] != end
        or through is None
        or through.date() < end
        or end == datetime.now(UTC).date()
    )
    provenance = Provenance(
        start_date=start,
        end_date=end,
        coverage_start=coverage[0],
        coverage_end=coverage[1],
        data_through=through,
        last_successful_refresh=built,
        partial=partial,
        quality=quality,
        sources=sources,
    )
    return Series(
        metric=metric,
        unit=spec.unit,
        granularity=grain,
        start_date=start,
        end_date=end,
        row_count=len(records),
        data=[Point(**dict(r)) for r in records],
        provenance=provenance,
    )
