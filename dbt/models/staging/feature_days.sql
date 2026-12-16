select recorded_date as report_date, feature_name, user_id, sum(usage_count)::bigint as uses
from {{ source('raw','feature_usage') }}
group by recorded_date, feature_name, user_id
