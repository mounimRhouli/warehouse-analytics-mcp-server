# Warehouse operations

## Deployment boundary

Run one stdio subprocess per trusted MCP client. A fleet of clients needs an explicit connection budget because each process can open five PostgreSQL connections. The database holds a single warehouse. A deployment that serves distinct organizations needs tenant isolation before it accepts those organizations’ data.

The tested stack is recorded in `uv.lock`, `compose.yaml` and `Dockerfile.airflow`. The Compose file runs single-node development services on loopback. Use a managed or replicated PostgreSQL and Kafka deployment with backups, TLS and monitored capacity for production availability. Keep service logs on stderr so stdout remains available for MCP.

## Provision and upgrade

1. Back up the database and roles. Install the release from a checkout with `uv sync --locked --no-dev --extra pipeline`. Set `WAREHOUSE_PROJECT_DIR` to that checkout when invoking the packaged admin CLI outside it.
2. Supply the migration login through `WAREHOUSE_ADMIN_URL` and run `warehouse-admin migrate`. This login needs to create schemas, roles and database objects. Applied migrations are checksummed, transactionally recorded and protected by an advisory lock. The migration accepts the original raw and reporting tables in place.
3. Create three independent login roles. Grant them membership in `warehouse_reader`, `warehouse_ingest` and `warehouse_publisher` respectively. For example, execute `CREATE ROLE analytics_job LOGIN IN ROLE warehouse_publisher` and set its password interactively with `\password analytics_job`. Supply the publisher login to the scheduled job as `WAREHOUSE_ADMIN_URL`. Use the same publisher identity for subsequent builds because it owns the private dbt views.
4. On an existing database, run a full refresh and inspect the dbt source checks. The original random demo seed could generate churn or feature usage before signup. Investigate invalid rows at their source. The build reports errors while retaining the previous published snapshot. Confirm that a known customer, order and event produce the expected metrics after migration.
5. Seed only a disposable database with `warehouse-admin seed`. Stable fixture identifiers allow repeated seeding. Use `warehouse-admin refresh --full-refresh` to populate the reporting tables. Set `DATABASE_URL` on the MCP host to the dedicated reader and run `warehouse-mcp`.

The reader has SELECT access to the reporting schema, including pseudonymous user-day facts used for distinct counts. It cannot access raw emails, rejection payloads or writer tools. Supply credentials through the service environment or a secret manager. Use certificate verification for a remote database, for example `sslmode=verify-full` with a trusted CA. Make the CA available to both asyncpg and dbt/libpq. The publisher accepts TCP PostgreSQL URLs with the optional `sslmode` query parameter.

## Metric behavior

- Reporting uses inclusive UTC dates and Monday-starting weeks. Active users and feature users are distinct within the requested bucket. Refund rate divides refunded orders by all orders in the bucket. Churn is the exposure-weighted fraction of opening accounts that churned, with account-days as the denominator.
- MRR uses the final available daily snapshot in a period. Its plan values are fixed at €0, €29, €99 and €499 per month and assume a user's plan applies throughout the recorded subscription. Deployments with plan-change history, negotiated prices, multiple currencies or invoice-based MRR must supply an appropriate subscription model before relying on these definitions.
- Feature adoption divides distinct users of a feature by the registered account population at the bucket end. A feature with no observed usage has no row. A missing side in a comparison yields null. Percentage change is also null for a zero baseline. Compare equal-length windows and inspect both provenance records for partial data.
- A reporting day can be present when a source has stopped arriving. Each answer carries the earliest relevant source watermark and the time of the last publication. A missing watermark is unknown. A future watermark or a source/publication older than 48 hours is stale. `data_through` records the latest observed business timestamp, not a guarantee that every event has arrived. A quiet source can legitimately trigger an alert.

## Refresh, backfill and scheduling

Run `warehouse-admin refresh` nightly. dbt owns the transformation SQL and builds private views in `warehouse_build`. The publisher copies the relevant reporting dates and their source watermarks together under one repeatable-read transaction. The raw seed has no second copy of the reporting formulas. Concurrent admin jobs fail fast on the advisory lock.

A normal run reprocesses the previous successful publication date minus six days through today. This widens the window automatically after downtime. Use `warehouse-admin refresh --since YYYY-MM-DD` for older corrections, or `--full-refresh` for all dates. Backfill from the earliest affected date after changing old prices, account lifecycles or deleted records. A failed run appears in pipeline status and a later successful run can recover it.

Build `Dockerfile.airflow` and deploy its DAG to your Airflow environment. The job runs at 02:00 UTC. Its publisher credential is separate from the scheduler metadata database. Route failures of both `publish` and `check_freshness` to your on-call destination. The repository exercises those tasks against a real Airflow runtime. Configure your own Airflow metadata database, executor and notifications for deployment.

## Kafka and replay

Provision the topic, retention, replication policy and broker ACLs on the production cluster. Give the producer write access and the consumer read/group access to that topic. Set `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `KAFKA_GROUP_ID` and `INGEST_DATABASE_URL` separately from the MCP environment. Set `KAFKA_SECURITY_PROTOCOL=SSL` or `SASL_SSL` for a remote broker. Configure `KAFKA_SSL_CAFILE` and, for SASL, `KAFKA_USERNAME`, `KAFKA_PASSWORD` and a password-based SASL mechanism.

For the local seeded demo, run `python kafka_consumer.py` and then `python kafka_producer.py --count 10` with the local broker configured. The producer’s default UUID is the first demo user. For another user supply `--user-id UUID`. Version 1 records require an event UUID, matching warehouse user UUID, session, event name and timezone-aware event timestamp.

Event inserts and rejection records commit to PostgreSQL before Kafka acknowledges the offset. A replay keeps the original event UUID. Invalid data and unknown users go into `raw.event_rejections`, keyed by topic, partition and offset. Only ingest operators should access the original bytes. Apply a retention policy appropriate to your data. For a rejected event, correct its source or provision the missing user, then republish the corrected record with the same event ID. Keep the original rejection as an audit record.

## Monitoring and recovery

Monitor tool latency, result limits, timeouts, pool saturation, failed refreshes, source age and rejected-event growth. The server honors `LOG_LEVEL`, uses a five-second pool acquisition timeout, ten-second query deadline and a twenty-second request deadline. Each client process admits 180 tool calls per minute. Broker status reports lag at the last observation. Monitor consumer-group lag at the broker as well, since a stopped consumer cannot update its own observation.

For a deployment load test, record dataset size, client count, date range and p50/p95 latency for the representative queries. Begin with a one-second p95 target for ordinary thirty-day reads, then set an agreed target for the actual warehouse. The small acceptance fixture verifies behavior and gives a local baseline. Large feature-cardinality workloads should be tested against representative data with query plans.

Back up PostgreSQL with `pg_dump -Fc` or a managed backup, and preserve role definitions separately. Restore into a new database. Verify reporting rows, source watermarks, reader grants and a known MCP answer before redirecting connections. Preserve Kafka retention long enough to replay the recovery interval, and coordinate restored database contents with consumer offsets. After an application rollback, use the compatible schema or the verified restored database. The published tables and refresh metadata are committed together.

To rehearse on a disposable Compose stack, set `COMPOSE_PROJECT_NAME` before starting it and run `bash scripts/verify-operations.sh`. The script creates unique databases, runs the DAG, dumps and restores the database, compares all rows in seven reporting relations, and removes its temporary resources. CI also tests a crash between the database commit and offset acknowledgement.
