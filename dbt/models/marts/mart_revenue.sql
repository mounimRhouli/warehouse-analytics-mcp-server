select d.report_date,
       coalesce(sum(o.amount_eur) filter (where status = 'completed'), 0)::numeric as total_eur,
       count(status) filter (where status = 'completed')::integer as order_count,
       avg(o.amount_eur) filter (where status = 'completed') as avg_order_eur,
       count(status) filter (where status = 'refunded')::numeric / nullif(count(status), 0) as refund_rate,
       count(status)::integer as all_orders,
       count(status) filter (where status = 'refunded')::integer as refunded_orders
from {{ ref('calendar') }} d left join {{ ref('stg_orders') }} o on o.order_date = d.report_date
group by d.report_date
