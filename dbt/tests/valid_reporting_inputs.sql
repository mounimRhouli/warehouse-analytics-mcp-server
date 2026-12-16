select order_id::text as invalid_id from {{ source('raw','orders') }}
where currency <> 'EUR' or amount_eur < 0
union all
select usage_id::text from {{ source('raw','feature_usage') }} f
join {{ ref('stg_users') }} u using (user_id)
where f.usage_count < 1 or f.recorded_date < u.signup_date
