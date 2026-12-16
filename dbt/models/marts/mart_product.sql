select f.report_date, f.feature_name, count(*)::integer as unique_users,
       sum(f.uses)::bigint as total_uses,
       count(*)::numeric / nullif(max(u.registered_accounts),0) as adoption_rate
from {{ ref('feature_days') }} f join {{ ref('mart_users') }} u using (report_date)
group by f.report_date, f.feature_name
