select user_id from {{ ref('stg_users') }} where churn_date < signup_date
