#!/usr/bin/env bash
# Run against the disposable Compose stack. All database names are generated here.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${COMPOSE_PROJECT_NAME:?Specify the test Compose project}"
: "${WAREHOUSE_DEV_PASSWORD:?Set the test PostgreSQL password}"
suffix=$(python -c 'import uuid; print(uuid.uuid4().hex[:14])')
database="ops_${suffix}"
restore="restore_${suffix}"
publisher="job_${suffix}"
image="warehouse-airflow-test:${suffix}"
pg() { docker compose exec -T postgres "$@"; }
cleanup() {
  pg dropdb -U postgres --if-exists "$restore" || true
  pg dropdb -U postgres --if-exists "$database" || true
  pg psql -X -U postgres -d postgres -c "drop role if exists $publisher" >/dev/null || true
  pg rm -f "/tmp/$database.dump" || true
  docker image rm "$image" >/dev/null 2>&1 || true
}
trap cleanup EXIT
pg createdb -U postgres "$database"
# Build the scheduler artifact from this checkout, with the exact application lock.
docker build --quiet -f Dockerfile.airflow -t "$image" .
export WAREHOUSE_ADMIN_URL="postgresql://postgres:${WAREHOUSE_DEV_PASSWORD}@postgres:5432/$database"
docker run --rm --network "${COMPOSE_PROJECT_NAME}_default" -e WAREHOUSE_ADMIN_URL \
  --entrypoint bash "$image" -ec 'warehouse-admin migrate && warehouse-admin seed'
pg psql -X -v ON_ERROR_STOP=1 -U postgres -d "$database" -v role="$publisher" <<'SQL'
\getenv password POSTGRES_PASSWORD
CREATE ROLE :"role" LOGIN PASSWORD :'password' IN ROLE warehouse_publisher;
SQL
export WAREHOUSE_ADMIN_URL="postgresql://${publisher}:${WAREHOUSE_DEV_PASSWORD}@postgres:5432/$database"
docker run --rm --network "${COMPOSE_PROJECT_NAME}_default" -e WAREHOUSE_ADMIN_URL \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/warehouse-airflow.db \
  --entrypoint bash "$image" -ec '
    airflow db migrate
    airflow dags reserialize
    airflow dags test analytics_pipeline_nightly
    warehouse-admin check-freshness
  '
test "$(pg psql -At -U postgres -d "$database" -c "select count(*) from analytics.refresh_runs where status='success'")" = 1
pg pg_dump -U postgres -Fc -d "$database" -f "/tmp/$database.dump"
pg createdb -U postgres "$restore"
pg pg_restore -U postgres --exit-on-error -d "$restore" "/tmp/$database.dump"
for relation in daily_revenue user_metrics product_metrics feature_days activity_days source_status refresh_runs; do
  query="select md5(string_agg(row_to_json(t)::text, ',' order by row_to_json(t)::text)) from analytics.$relation t"
  original=$(pg psql -At -U postgres -d "$database" -c "$query")
  recovered=$(pg psql -At -U postgres -d "$restore" -c "$query")
  test -n "$original" && test "$original" = "$recovered" || exit 1
done
echo "Airflow publication, freshness and seven restored relation checks passed."
