"""Create a private database and logins on the explicitly supplied integration server."""

import asyncio
import os
import secrets
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

import asyncpg
import pytest

ROOT = Path(__file__).resolve().parents[1]
A = "00000000-0000-4000-a000-000000000001"
B = "00000000-0000-4000-a000-000000000002"


def admin(url, *args, check=True):
    return subprocess.run(
        [sys.executable, "-m", "warehouse.admin", *args],
        cwd=ROOT,
        env={**os.environ, "WAREHOUSE_ADMIN_URL": url},
        check=check,
        timeout=240,
    )


@dataclass(repr=False)
class Database:
    admin: str
    reader: str
    ingest: str
    publisher: str


@pytest.fixture(scope="session")
def db():
    base = os.getenv("WAREHOUSE_TEST_ADMIN_URL")
    if not base:
        pytest.skip("Set WAREHOUSE_TEST_ADMIN_URL to an isolated PostgreSQL instance")
    parsed = urlsplit(base)
    identifier = "wtest_" + uuid4().hex[:16]
    host = parsed.netloc.rsplit("@", 1)[-1]
    db_url = urlunsplit(parsed._replace(path="/" + identifier))
    password = secrets.token_hex(20)
    roles = [identifier + "_r", identifier + "_i", identifier + "_p"]

    def login(role):
        return urlunsplit(
            parsed._replace(netloc=f"{role}:{password}@{host}", path="/" + identifier)
        )

    database = Database(db_url, login(roles[0]), login(roles[1]), login(roles[2]))

    async def provision():
        master = await asyncpg.connect(base)
        try:
            await master.execute(f'create database "{identifier}"')
        finally:
            await master.close()
        c = await asyncpg.connect(db_url, server_settings={"timezone": "UTC"})
        try:
            # Upgrade an installation made with the original schema and preserve its user.
            await c.execute((ROOT / "sql/01_schema.sql").read_text(encoding="utf8"))
            await c.execute(
                f"insert into raw.users(user_id,email,plan,created_at) values('{A}','a@example.invalid','starter',current_date-2)"
            )
        finally:
            await c.close()
        admin(db_url, "migrate")
        admin(db_url, "migrate")
        c = await asyncpg.connect(db_url, server_settings={"timezone": "UTC"})
        try:
            for role, group in zip(
                roles, ("warehouse_reader", "warehouse_ingest", "warehouse_publisher"), strict=True
            ):
                await c.execute(
                    f"create role \"{role}\" login password '{password}' in role {group}"
                )
            tx = c.transaction()
            await tx.start()
            seed = (ROOT / "sql/02_seed.sql").read_text(encoding="utf8")
            await c.execute(seed)
            await c.execute(seed)
            assert await c.fetchval("select count(*) from raw.users") == 91
            assert await c.fetchval("select count(*) from raw.events") == 90
            assert await c.fetchval("select count(*) from raw.feature_usage") == 90
            await tx.rollback()
            await c.execute(f"""insert into raw.users(user_id,email,plan,created_at,churned_at)
                values('{B}','b@example.invalid','pro',current_date-1,current_date);
                insert into raw.events(user_id,session_id,event_name,occurred_at)
                select '{A}','s','click',current_date-2 from generate_series(1,3);
                insert into raw.events(user_id,session_id,event_name,occurred_at) values('{A}','s','click',now());
                insert into raw.orders(user_id,amount_eur,status,product_sku,created_at) values
                  ('{A}',10,'completed','a',current_date-2),('{A}',10,'refunded','b',current_date-1),
                  ('{A}',90,'completed','c',current_date-1),('{A}',100,'completed','d',current_date);
                insert into raw.feature_usage(user_id,feature_name,recorded_date) values
                  ('{A}','reports',current_date-2),('{A}','reports',current_date);""")
        finally:
            await c.close()
        admin(database.publisher, "refresh", "--full-refresh")

    async def cleanup():
        conn = await asyncpg.connect(base)
        try:
            await conn.execute(f'drop database if exists "{identifier}" with (force)')
            for role in roles:
                await conn.execute(f'drop role if exists "{role}"')
        finally:
            await conn.close()

    try:
        asyncio.run(provision())
        yield database
    finally:
        asyncio.run(cleanup())
