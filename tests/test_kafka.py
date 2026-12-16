import asyncio
import os
import subprocess
import sys
from uuid import UUID, uuid4

import asyncpg
import pytest
from conftest import ROOT, A
from kafka import KafkaConsumer, KafkaProducer
from kafka.structs import TopicPartition

from kafka_consumer import persist
from kafka_producer import make_event

pytestmark = [pytest.mark.integration, pytest.mark.kafka]


def test_replay_after_database_commit_and_quarantine(db):
    brokers = os.getenv("WAREHOUSE_TEST_KAFKA")
    if not brokers:
        pytest.skip("Set WAREHOUSE_TEST_KAFKA to an isolated broker")
    topic = "warehouse-test-" + uuid4().hex
    group = "reader-" + uuid4().hex
    producer = KafkaProducer(bootstrap_servers=brokers, acks="all")
    event = make_event(UUID(A))
    try:
        producer.send(topic, event.model_dump_json().encode(), partition=0).get(timeout=30)
        producer.send(topic, b"invalid event", partition=0).get(timeout=30)
        unknown = make_event(uuid4())
        producer.send(topic, unknown.model_dump_json().encode(), partition=0).get(timeout=30)
    finally:
        producer.close()
    env = {
        **os.environ,
        "KAFKA_TOPIC": topic,
        "KAFKA_BOOTSTRAP_SERVERS": brokers,
        "KAFKA_GROUP_ID": group,
        "INGEST_DATABASE_URL": db.ingest,
    }
    subprocess.run(
        [sys.executable, "kafka_producer.py", "--user-id", A, "--count", "1", "--delay", "0"],
        cwd=ROOT,
        env=env,
        check=True,
        timeout=60,
    )
    consumer = KafkaConsumer(
        bootstrap_servers=brokers,
        group_id=group,
        enable_auto_commit=False,
        consumer_timeout_ms=10000,
        auto_offset_reset="earliest",
    )
    tp = TopicPartition(topic, 0)
    try:
        consumer.assign([tp])
        consumer.seek_to_beginning(tp)
        record = next(consumer)

        async def persist_before_crash():
            conn = await asyncpg.connect(db.ingest)
            try:
                assert await persist(conn, record, consumer.highwater(tp)) == "accepted"
            finally:
                await conn.close()

        asyncio.run(persist_before_crash())
    finally:
        consumer.close(autocommit=False)
    subprocess.run(
        [sys.executable, "kafka_consumer.py", "--max-records", "4", "--idle-seconds", "30"],
        cwd=ROOT,
        env=env,
        check=True,
        timeout=80,
    )

    async def verify():
        conn = await asyncpg.connect(db.admin)
        try:
            assert (
                await conn.fetchval(
                    "select count(*) from raw.events where event_id=$1", event.event_id
                )
                == 1
            )
            reasons = await conn.fetch(
                "select reason from raw.event_rejections where topic=$1 order by record_offset",
                topic,
            )
            assert [r["reason"] for r in reasons] == ["invalid_event", "unknown_user"]
            state = await conn.fetchrow(
                "select * from analytics.ingestion_status where topic=$1", topic
            )
            assert (state["next_offset"], state["observed_lag"], state["rejected"]) == (4, 0, 2)
        finally:
            await conn.close()

    asyncio.run(verify())
    consumer = KafkaConsumer(bootstrap_servers=brokers, group_id=group, enable_auto_commit=False)
    try:
        assert consumer.committed(tp) == 4
    finally:
        consumer.close(autocommit=False)
