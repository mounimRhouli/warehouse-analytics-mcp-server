-- The dbt job can read source fields and publish snapshots without administering roles.
do $roles$
begin
    if not exists (select from pg_roles where rolname='warehouse_publisher') then
        create role warehouse_publisher nologin;
    end if;
end $roles$;
create schema if not exists warehouse_build;
grant usage, create on schema warehouse_build to warehouse_publisher;
grant usage on schema raw, analytics to warehouse_publisher;
grant select (user_id, plan, created_at, churned_at) on raw.users to warehouse_publisher;
grant select (order_id, amount_eur, currency, status, created_at) on raw.orders to warehouse_publisher;
grant select (user_id, occurred_at) on raw.events to warehouse_publisher;
grant select (usage_id, user_id, feature_name, usage_count, recorded_date) on raw.feature_usage to warehouse_publisher;
grant select, insert, delete on analytics.daily_revenue, analytics.user_metrics,
    analytics.product_metrics, analytics.activity_days, analytics.feature_days to warehouse_publisher;
grant select, insert, update on analytics.refresh_runs, analytics.source_status to warehouse_publisher;
grant usage on sequence analytics.refresh_runs_id_seq to warehouse_publisher;
