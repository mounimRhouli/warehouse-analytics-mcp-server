"""Persist a record or its rejection before acknowledging its Kafka offset."""

import argparse
import asyncio
import json
import logging
import os
import signal
import time

import asyncpg
from dotenv import load_dotenv
from kafka import KafkaConsumer
from kafka.structs import OffsetAndMetadata, TopicPartition
from pydantic import ValidationError

from warehouse.events import Event, broker_config

log = logging.getLogger("warehouse.ingest")


async def persist(conn, record, end_offset):
    """Commit outcome and observed position together. Replays use the original event identity."""
    key = (record.topic, record.partition, record.offset)
    async with conn.transaction():
        reason = None
        try:
            event = Event.model_validate_json(record.value or b"")
            async with conn.transaction():
                result = await conn.execute(
                    """insert into raw.events
                    (event_id,user_id,session_id,event_name,properties,occurred_at)
                    values($1,$2,$3,$4,$5,$6) on conflict(event_id) do nothing""",
                    event.event_id,
                    event.user_id,
                    event.session_id,
                    event.event_name,
                    json.dumps(event.properties, allow_nan=False),
                    event.occurred_at,
                )
            outcome = "accepted" if result == "INSERT 0 1" else "duplicate"
        except (ValidationError, ValueError, UnicodeError):
            reason = "invalid_event"
        except asyncpg.PostgresError as exc:
            if exc.sqlstate != "23503" and not exc.sqlstate.startswith("22"):
                raise
            reason = "unknown_user" if exc.sqlstate == "23503" else "invalid_field"
        if reason:
            await conn.execute(
                """insert into raw.event_rejections(topic,partition_id,record_offset,reason,payload)
                values($1,$2,$3,$4,$5) on conflict(topic,partition_id,record_offset) do nothing""",
                *key,
                reason,
                record.value or b"",
            )
            outcome = "rejected"
        await conn.execute(
            """insert into raw.ingest_progress(topic,partition_id,next_offset,observed_end,observed_at)
            values($1,$2,$3,$4,now()) on conflict(topic,partition_id) do update set
            next_offset=greatest(raw.ingest_progress.next_offset,excluded.next_offset),
            observed_end=excluded.observed_end,observed_at=excluded.observed_at""",
            record.topic,
            record.partition,
            record.offset + 1,
            end_offset,
        )
    return outcome


async def consume(max_records=None, idle_seconds=None):
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    conn = await asyncpg.connect(os.environ["INGEST_DATABASE_URL"], timeout=10, command_timeout=10)
    try:
        consumer = KafkaConsumer(
            os.getenv("KAFKA_TOPIC", "analytics.events"),
            **broker_config(),
            group_id=os.getenv("KAFKA_GROUP_ID", "warehouse-analytics-v1"),
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            max_poll_records=1,
        )
        try:
            processed = 0
            last = time.monotonic()
            while not stop.is_set() and (max_records is None or processed < max_records):
                batch = consumer.poll(timeout_ms=500, max_records=1)
                if not batch and idle_seconds and time.monotonic() - last > idle_seconds:
                    raise TimeoutError("No record received before idle deadline")
                for records in batch.values():
                    for record in records:
                        tp = TopicPartition(record.topic, record.partition)
                        for attempt in range(4):
                            try:
                                outcome = await persist(conn, record, consumer.highwater(tp))
                                break
                            except (
                                asyncpg.PostgresConnectionError,
                                asyncpg.SerializationError,
                                asyncpg.DeadlockDetectedError,
                                OSError,
                                TimeoutError,
                            ):
                                if attempt == 3:
                                    raise
                                log.warning(
                                    "retry=%d partition=%d offset=%d",
                                    attempt + 1,
                                    record.partition,
                                    record.offset,
                                )
                                await asyncio.sleep(2**attempt)
                                if conn.is_closed():
                                    conn = await asyncpg.connect(
                                        os.environ["INGEST_DATABASE_URL"],
                                        timeout=10,
                                        command_timeout=10,
                                    )
                        consumer.commit({tp: OffsetAndMetadata(record.offset + 1)})
                        log.info(
                            "topic=%s partition=%d offset=%d outcome=%s",
                            record.topic,
                            record.partition,
                            record.offset,
                            outcome,
                        )
                        last = time.monotonic()
                        processed += 1
        finally:
            consumer.close(autocommit=False)
    finally:
        await conn.close()


def main():
    load_dotenv()
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-records", type=int)
    parser.add_argument("--idle-seconds", type=int)
    args = parser.parse_args()
    asyncio.run(consume(args.max_records, args.idle_seconds))


if __name__ == "__main__":
    main()
