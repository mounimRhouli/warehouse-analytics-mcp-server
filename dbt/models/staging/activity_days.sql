select distinct (occurred_at at time zone 'UTC')::date as report_date, user_id
from {{ source('raw','events') }} where user_id is not null
