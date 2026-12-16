select (created_at at time zone 'UTC')::date as order_date, amount_eur, status
from {{ source('raw', 'orders') }}
