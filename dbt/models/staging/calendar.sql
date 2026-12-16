with bounds as (
    select least(
        (now() at time zone 'UTC')::date - 89,
        (select min(signup_date) from {{ ref('stg_users') }}),
        (select min(order_date) from {{ ref('stg_orders') }}),
        (select min((occurred_at at time zone 'UTC')::date) from {{ source('raw','events') }}),
        (select min(recorded_date) from {{ source('raw','feature_usage') }})
    ) as first_day, (now() at time zone 'UTC')::date as last_day
)
select first_day + n as report_date from bounds
cross join lateral generate_series(0, last_day - first_day) as n
