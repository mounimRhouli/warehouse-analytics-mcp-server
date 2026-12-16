"""Migrate, seed and publish the warehouse using separate administrative credentials."""

import argparse
import asyncio
import hashlib
import os
import subprocess
import sys
import tempfile
from datetime import UTC, date, datetime
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

import asyncpg

ROOT = Path(os.environ.get("WAREHOUSE_PROJECT_DIR", Path(__file__).resolve().parents[1]))
LOCK = 70129144
RELATIONS = {
    "daily_revenue": (
        "mart_revenue",
        "report_date,total_eur,order_count,avg_order_eur,refund_rate,all_orders,refunded_orders",
    ),
    "user_metrics": (
        "mart_users",
        "report_date,new_users,active_users,churned_users,mrr_eur,registered_accounts,opening_accounts,opening_churned",
    ),
    "product_metrics": (
        "mart_product",
        "report_date,feature_name,unique_users,total_uses,adoption_rate",
    ),
    "activity_days": ("activity_days", "report_date,user_id"),
    "feature_days": ("feature_days", "report_date,feature_name,user_id,uses"),
}
WATERMARKS = """
    select 'users' as source, greatest(max(created_at),max(churned_at)) as stamp from raw.users
    union all select 'orders',max(created_at) from raw.orders
    union all select 'events',max(occurred_at) from raw.events
    union all select 'feature_usage',max(recorded_date)::timestamptz from raw.feature_usage
"""


async def migrate(conn):
    async with conn.transaction():
        await conn.execute("create schema if not exists warehouse_meta")
        await conn.execute("""create table if not exists warehouse_meta.migrations
                          (version int primary key, checksum text not null, applied_at timestamptz default now())""")
        for version, name in enumerate(
            ("01_schema.sql", "002_reporting.sql", "003_publisher.sql"), 1
        ):
            sql = (ROOT / "sql" / name).read_text(encoding="utf-8")
            checksum = hashlib.sha256(sql.encode()).hexdigest()
            prior = await conn.fetchval(
                "select checksum from warehouse_meta.migrations where version=$1", version
            )
            if prior is None:
                await conn.execute(sql)
                await conn.execute(
                    "insert into warehouse_meta.migrations(version,checksum) values($1,$2)",
                    version,
                    checksum,
                )
            elif prior != checksum:
                raise RuntimeError(f"Applied migration {version} has changed")


def build(dsn, full):
    parts = urlsplit(dsn)
    opts = parse_qs(parts.query)
    if set(opts) - {"sslmode"}:
        raise ValueError("Use a PostgreSQL URL with sslmode and PGSSL* environment variables")
    env = {
        **os.environ,
        "WAREHOUSE_DB_HOST": parts.hostname or "localhost",
        "WAREHOUSE_DB_PORT": str(parts.port or 5432),
        "WAREHOUSE_DB_USER": unquote(parts.username or ""),
        "DBT_ENV_SECRET_WAREHOUSE_PASSWORD": unquote(parts.password or ""),
        "WAREHOUSE_DB_NAME": unquote(parts.path.lstrip("/")),
        "WAREHOUSE_DB_SSLMODE": opts.get("sslmode", ["prefer"])[0],
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    dbt = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    args = [
        str(dbt),
        "build",
        "--project-dir",
        str(ROOT / "dbt"),
        "--profiles-dir",
        str(ROOT / "dbt"),
    ]
    if full:
        args.append("--full-refresh")
    with tempfile.TemporaryDirectory(prefix="warehouse-dbt-") as work:
        args.extend(
            ["--target-path", str(Path(work) / "target"), "--log-path", str(Path(work) / "logs")]
        )
        subprocess.run(args, env=env, check=True, timeout=1200)


async def refresh(conn, dsn, full=False, since=None):
    today = datetime.now(UTC).date()
    if since and since > today:
        raise ValueError("Backfill start is in the future")
    await conn.execute(
        "update analytics.refresh_runs set status='failed',finished_at=now() where status='running'"
    )
    previous = await conn.fetchval(
        "select max(finished_at)::date from analytics.refresh_runs where status='success'"
    )
    full = full or previous is None
    mode = "full" if full else ("backfill" if since else "incremental")
    run_id = await conn.fetchval(
        "insert into analytics.refresh_runs(mode,status) values($1,'running') returning id", mode
    )
    try:
        await asyncio.to_thread(build, dsn, full)
        async with conn.transaction(isolation="repeatable_read"):
            first = (
                None
                if full
                else since or await conn.fetchval("select least($1::date,current_date)-6", previous)
            )
            for target, (model, columns) in RELATIONS.items():
                predicate = " where report_date >= $1" if first else ""
                args = (first,) if first else ()
                await conn.execute(f"delete from analytics.{target}{predicate}", *args)
                await conn.execute(
                    f"insert into analytics.{target} ({columns}) select {columns} from warehouse_build.{model}"
                    + (predicate + " and" if first else " where")
                    + " report_date <= current_date",
                    *args,
                )
            await conn.execute(
                f"""insert into analytics.source_status(source,data_through,refreshed_at,run_id)
                select source,stamp,now(),$1 from ({WATERMARKS}) w
                on conflict (source) do update set data_through=excluded.data_through,
                refreshed_at=excluded.refreshed_at,run_id=excluded.run_id""",
                run_id,
            )
            await conn.execute(
                """update analytics.refresh_runs set finished_at=clock_timestamp(),
                               status='success',window_start=$2 where id=$1""",
                run_id,
                first,
            )
    except BaseException:
        await conn.execute(
            "update analytics.refresh_runs set status='failed',finished_at=now() where id=$1",
            run_id,
        )
        raise


async def run(args):
    dsn = os.environ["WAREHOUSE_ADMIN_URL"]
    conn = await asyncpg.connect(
        dsn, timeout=10, command_timeout=1200, server_settings={"timezone": "UTC"}
    )
    try:
        if not await conn.fetchval("select pg_try_advisory_lock($1)", LOCK):
            raise RuntimeError("Another warehouse administration job is running")
        if args.command == "migrate":
            await migrate(conn)
        elif args.command == "seed":
            async with conn.transaction():
                await conn.execute((ROOT / "sql/02_seed.sql").read_text(encoding="utf-8"))
        elif args.command == "refresh":
            await refresh(conn, dsn, args.full_refresh, args.since)
        elif args.command == "check-freshness":
            from warehouse.metrics import source_health

            statuses = await source_health(conn)
            stale = [name for name, state in statuses.items() if state.quality != "fresh"]
            if stale:
                raise RuntimeError("Sources outside freshness target: " + ", ".join(stale))
    finally:
        await conn.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("migrate", "seed", "check-freshness"):
        commands.add_parser(name)
    refresh_cmd = commands.add_parser("refresh")
    mode = refresh_cmd.add_mutually_exclusive_group()
    mode.add_argument("--full-refresh", action="store_true")
    mode.add_argument("--since", type=date.fromisoformat)
    asyncio.run(run(parser.parse_args()))


if __name__ == "__main__":
    main()
