import asyncio
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest

from conftest import admin

pytestmark = pytest.mark.integration


def test_rejected_build_preserves_last_published_snapshot(db):
    async def query(sql):
        conn = await asyncpg.connect(db.admin)
        try:
            return await conn.fetch(sql)
        finally:
            await conn.close()

    published = "select * from analytics.daily_revenue order by report_date"
    watermarks = "select * from analytics.source_status order by source"
    before = asyncio.run(query(published))
    prior = asyncio.run(query(watermarks))
    asyncio.run(query("update raw.orders set currency='USD' where product_sku='a'"))
    try:
        assert admin(db.publisher, "refresh", check=False).returncode != 0
        assert asyncio.run(query(published)) == before
        assert asyncio.run(query(watermarks)) == prior
        status = asyncio.run(
            query("select status from analytics.refresh_runs order by id desc limit 1")
        )
        assert status[0]["status"] == "failed"
    finally:
        asyncio.run(query("update raw.orders set currency='EUR' where product_sku='a'"))
        since = (datetime.now(UTC).date() - timedelta(days=2)).isoformat()
        admin(db.publisher, "refresh", "--since", since)
    assert asyncio.run(query(published)) == before
