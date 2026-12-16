import asyncio
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest
from mcp.server.mcpserver.exceptions import ToolError

import server
from warehouse.metrics import MAX_ROWS, series, source_health

pytestmark = pytest.mark.integration


def test_reader_pool_concurrency_cancel_and_shutdown(db, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", db.reader)

    async def probe():
        async with server.lifespan(server.app):
            results = await asyncio.gather(*(server.query_metric("mrr") for _ in range(8)))
            assert all(result.data == results[0].data for result in results)
            started = asyncio.Event()

            async def slow_request():
                async with server.reading("cancel_test") as conn:
                    started.set()
                    await conn.execute("select pg_sleep(5)")

            task = asyncio.create_task(slow_request())
            await started.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert (await server.query_metric("new_users")).row_count > 0
            assert server.pool.get_size() <= 5
        assert server.pool is None

    asyncio.run(probe())


def test_refuse_admin_credentials(db, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", db.admin)

    async def probe():
        with pytest.raises(RuntimeError, match="dedicated warehouse_reader"):
            async with server.lifespan(server.app):
                pytest.fail("Admin credentials reached the serving state")
        assert server.pool is None

    asyncio.run(probe())


def test_result_cap_and_stale_partial_coverage(db):
    async def probe():
        c = await asyncpg.connect(db.admin)
        tx = c.transaction()
        await tx.start()
        try:
            today = datetime.now(UTC).date()
            await c.execute("""update analytics.source_status set data_through=now()-interval '4 days'
                               where source='users'""")
            health = await source_health(c)
            result = await series(c, "mrr", today - timedelta(days=2), today, "daily", health)
            assert result.provenance.quality == "stale" and result.provenance.partial
            await c.execute(
                """insert into analytics.feature_days(report_date,feature_name,user_id,uses)
                               select current_date, 'limit-' || n, gen_random_uuid(), 1
                               from generate_series(1,$1::int) n""",
                MAX_ROWS + 1,
            )
            with pytest.raises(ToolError, match="result_limit"):
                await series(c, "feature_adoption", today, today, "daily", health)
        finally:
            await tx.rollback()
            await c.close()

    asyncio.run(probe())
