-- Upgrade the original reporting tables in place. Raw records retain their identities.
alter table analytics.daily_revenue add column if not exists all_orders bigint;
alter table analytics.daily_revenue add column if not exists refunded_orders bigint;
alter table analytics.user_metrics add column if not exists registered_accounts bigint;
alter table analytics.user_metrics add column if not exists opening_accounts bigint;
alter table analytics.user_metrics add column if not exists opening_churned bigint;
alter table analytics.product_metrics alter column total_uses type bigint;

create table analytics.activity_days (
    report_date date not null, user_id uuid not null, primary key (report_date, user_id)
);
create table analytics.feature_days (
    report_date date not null, feature_name text not null, user_id uuid not null, uses bigint not null,
    primary key (report_date, feature_name, user_id)
);
create table analytics.refresh_runs (
    id bigint generated always as identity primary key,
    started_at timestamptz not null default clock_timestamp(),
    finished_at timestamptz, mode text not null,
    status text not null check (status in ('running','success','failed')),
    window_start date
);
create table analytics.source_status (
    source text primary key, data_through timestamptz, refreshed_at timestamptz not null,
    run_id bigint not null references analytics.refresh_runs(id)
);
create table raw.event_rejections (
    topic text not null, partition_id integer not null, record_offset bigint not null,
    reason text not null, payload bytea not null, received_at timestamptz not null default now(),
    primary key(topic,partition_id,record_offset)
);
create table raw.ingest_progress (
    topic text not null, partition_id integer not null, next_offset bigint not null,
    observed_end bigint, observed_at timestamptz not null, primary key(topic,partition_id)
);
create view analytics.ingestion_status as
select p.topic, p.partition_id, p.next_offset, greatest(0,p.observed_end-p.next_offset) as observed_lag,
       p.observed_at, (select count(*) from raw.event_rejections r
       where r.topic=p.topic and r.partition_id=p.partition_id) as rejected
from raw.ingest_progress p;

do $roles$
begin
    if not exists (select from pg_roles where rolname='warehouse_reader') then
        create role warehouse_reader nologin;
    end if;
    if not exists (select from pg_roles where rolname='warehouse_ingest') then
        create role warehouse_ingest nologin;
    end if;
end $roles$;
grant usage on schema analytics to warehouse_reader;
grant select on analytics.daily_revenue, analytics.user_metrics, analytics.product_metrics,
    analytics.activity_days, analytics.feature_days, analytics.refresh_runs,
    analytics.source_status, analytics.ingestion_status to warehouse_reader;
grant usage on schema raw to warehouse_ingest;
grant insert on raw.events, raw.event_rejections, raw.ingest_progress to warehouse_ingest;
grant select (event_id) on raw.events to warehouse_ingest;
grant select (topic,partition_id,record_offset) on raw.event_rejections to warehouse_ingest;
grant select, update on raw.ingest_progress to warehouse_ingest;
