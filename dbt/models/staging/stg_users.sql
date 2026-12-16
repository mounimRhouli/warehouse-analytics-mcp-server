select user_id, (created_at at time zone 'UTC')::date as signup_date,
       (churned_at at time zone 'UTC')::date as churn_date,
       case plan when 'starter' then 29 when 'pro' then 99 when 'enterprise' then 499 else 0 end as plan_eur
from {{ source('raw', 'users') }}
