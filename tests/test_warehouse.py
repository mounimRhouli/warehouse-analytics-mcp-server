import asyncio
import json
import os
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from time import perf_counter

import asyncpg
import pytest
from conftest import ROOT, A, admin

from warehouse.metrics import CATALOG

pytestmark = pytest.mark.integration


async def exercise_reader(db):
    env = {**os.environ, "DATABASE_URL": db.reader}
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "server.py",
        cwd=ROOT,
        env=env,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
    )
    seq = 0

    async def send(method, params, notification=False):
        nonlocal seq
        seq += 1
        message = {"jsonrpc": "2.0", "method": method, "params": params}
        if not notification:
            message["id"] = seq
        proc.stdin.write((json.dumps(message) + "\n").encode())
        await proc.stdin.drain()
        if not notification:
            while True:
                line = await asyncio.wait_for(proc.stdout.readline(), 15)
                assert line, "Server exited during request"
                reply = json.loads(line)
                if reply.get("id") == seq:
                    return reply

    async def call(tool, **args):
        reply = await send("tools/call", {"name": tool, "arguments": args})
        result = reply["result"]
        assert not result.get("isError"), result["content"]
        return result["structuredContent"]

    today = datetime.now(UTC).date()
    start = today - timedelta(days=2)
    dates = {"start_date": start.isoformat(), "end_date": today.isoformat()}
    try:
        await send(
            "initialize",
            {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": {"name": "ci", "version": "1"},
            },
        )
        await send("notifications/initialized", {}, True)
        discovered = await send("tools/list", {})
        assert {t["name"] for t in discovered["result"]["tools"]} == {
            "query_metric",
            "list_available_metrics",
            "get_dashboard_data",
            "generate_dashboard_code",
            "compare_periods",
            "get_pipeline_status",
        }
        assert all(t.get("outputSchema") for t in discovered["result"]["tools"])
        assert all(t["annotations"]["readOnlyHint"] for t in discovered["result"]["tools"])
        catalog = await call("list_available_metrics")
        assert len(catalog["metrics"]) == 7
        expected = {
            "daily_revenue": [10, 90, 100],
            "new_users": [1, 1, 0],
            "active_users": [1, 0, 1],
            "mrr": [29, 128, 29],
            "refund_rate": [0, Decimal("0.5"), 0],
            "churn_rate": [None, 0, Decimal("0.5")],
            "feature_adoption": [1, Decimal("0.5")],
        }
        for name, values in expected.items():
            result = await call("query_metric", metric=name, **dates)
            assert [
                Decimal(p["value"]) if p["value"] is not None else None for p in result["data"]
            ] == values
            assert result["provenance"]["quality"] == "fresh"
            assert result["provenance"]["coverage_start"] == start.isoformat()
        before = await call(
            "query_metric",
            metric="mrr",
            start_date=(start - timedelta(days=1)).isoformat(),
            end_date=(start - timedelta(days=1)).isoformat(),
        )
        assert Decimal(before["data"][0]["value"]) == 0
        for metric in CATALOG:
            for grain in ("weekly", "monthly"):
                assert (await call("query_metric", metric=metric, granularity=grain, **dates))[
                    "data"
                ]
        for dashboard in (
            "revenue_overview",
            "user_growth",
            "product_adoption",
            "executive_summary",
        ):
            result = await call("get_dashboard_data", dashboard_type=dashboard, days=3)
            summary = result["summary"]
            if "mrr" in summary:
                assert Decimal(str(summary["mrr"])) == 29
            if "active_users" in summary:
                assert Decimal(str(summary["active_users"])) == 1
            if "refund_rate" in summary:
                assert Decimal(str(summary["refund_rate"])) == Decimal("0.25")
            if "feature_adoption" in summary:
                assert summary["feature_adoption"][0]["unique_users"] == 1
        prev = await call(
            "compare_periods",
            metric="mrr",
            start_date=today.isoformat(),
            end_date=today.isoformat(),
        )
        assert Decimal(prev["comparisons"][0]["absolute_change"]) == -99
        zero = await call(
            "compare_periods",
            metric="mrr",
            start_date=start.isoformat(),
            end_date=start.isoformat(),
        )
        assert zero["comparisons"][0]["percent_change"] is None
        for args in (
            {"granularity": "occasionally"},
            {"start_date": "2300-01-01"},
            {"start_date": "2000-01-01"},
        ):
            reply = await send(
                "tools/call", {"name": "query_metric", "arguments": {"metric": "mrr", **args}}
            )
            assert "error" in reply or reply["result"].get("isError")
        conn = await asyncpg.connect(db.reader)
        try:
            for metric in CATALOG:
                sql = (
                    await call(
                        "generate_dashboard_code", metric=metric, output_format="sql_query", days=3
                    )
                )["code"]
                rows = await conn.fetch(sql)
                assert [r["value"] for r in rows] == expected[metric]
                html = (
                    await call(
                        "generate_dashboard_code", metric=metric, output_format="html_chart", days=3
                    )
                )["code"]
                assert html.count("<tr><td>") == len(rows)
                code = (
                    await call(
                        "generate_dashboard_code",
                        metric=metric,
                        output_format="plotly_python",
                        days=3,
                    )
                )["code"]
                scope = {"__name__": "generated_chart"}
                # Execute the catalog-generated fixture so the test covers its database bindings.
                exec(compile(code, "generated_chart.py", "exec"), scope)  # noqa: S102
                figure = await scope["build_figure"]()
                assert sum(len(t.x) for t in figure.data) == len(rows)
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await conn.execute("update analytics.user_metrics set mrr_eur=0 where false")
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await conn.fetch("select email from raw.users limit 0")
        finally:
            await conn.close()
        status = await call("get_pipeline_status")
        assert status["latest_run"]["status"] == "success"
        timings = []
        for _ in range(20):
            then = perf_counter()
            await call("query_metric", metric="mrr", **dates)
            timings.append((perf_counter() - then) * 1000)
        print(f"warm stdio mrr ({len(timings)} calls), p95={sorted(timings)[18]:.1f}ms")
    finally:
        proc.stdin.close()
        await asyncio.wait_for(proc.wait(), 15)


def test_stdio_business_answers_and_generated_code(db, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", db.reader)
    asyncio.run(exercise_reader(db))


def test_late_corrections_and_rebuild_agree(db):
    async def apply(sql):
        c = await asyncpg.connect(db.admin)
        try:
            return await c.fetch(sql)
        finally:
            await c.close()

    # Restore changed inputs so other suites can reuse the deterministic fixture.
    asyncio.run(
        apply(f"""insert into raw.orders(user_id,amount_eur,status,product_sku,created_at)
        values('{A}',7,'completed','late',current_date-2)""")
    )
    asyncio.run(apply("update raw.orders set status='refunded' where product_sku='c'"))
    try:
        admin(db.publisher, "refresh")
        admin(db.publisher, "refresh")
        sql = "select report_date,total_eur,refunded_orders from analytics.daily_revenue order by report_date"
        incremental = asyncio.run(apply(sql))
        assert incremental[-3]["total_eur"] == 17 and incremental[-2]["refunded_orders"] == 2
        admin(db.publisher, "refresh", "--full-refresh")
        assert incremental == asyncio.run(apply(sql))
    finally:
        asyncio.run(apply("delete from raw.orders where product_sku='late'"))
        asyncio.run(apply("update raw.orders set status='completed' where product_sku='c'"))
        admin(db.publisher, "refresh")


def test_stale_watermark_fails_even_with_current_reporting_dates(db):
    asyncio.run(set_watermark(db, True))
    try:
        assert admin(db.publisher, "check-freshness", check=False).returncode != 0
    finally:
        asyncio.run(set_watermark(db, False))
    admin(db.publisher, "check-freshness")


async def set_watermark(db, old):
    c = await asyncpg.connect(db.admin)
    try:
        await c.execute(
            "update analytics.source_status set data_through=$1 where source='events'",
            datetime.now(UTC) - timedelta(days=10 if old else 0),
        )
    finally:
        await c.close()
