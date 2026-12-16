with signups as (
    select signup_date as day, count(*) as n, sum(plan_eur) as mrr
    from {{ ref('stg_users') }} group by signup_date
), churn as (
    select churn_date as day, count(*) as n, sum(plan_eur) as mrr,
           count(*) filter (where signup_date < churn_date) as opening_churned
    from {{ ref('stg_users') }} where churn_date is not null group by churn_date
), activity as (
    select report_date, count(*) as n from {{ ref('activity_days') }} group by report_date
), daily as (
    select d.report_date, coalesce(s.n,0)::integer as new_users,
           coalesce(a.n,0)::integer as active_users, coalesce(c.n,0)::integer as churned_users,
           coalesce(c.opening_churned,0)::integer as opening_churned,
           coalesce(s.mrr,0) - coalesce(c.mrr,0) as mrr_change
    from {{ ref('calendar') }} d
    left join signups s on s.day=d.report_date
    left join churn c on c.day=d.report_date
    left join activity a using (report_date)
)
select report_date, new_users, active_users, churned_users,
       sum(mrr_change) over (order by report_date) as mrr_eur,
       sum(new_users) over (order by report_date) as registered_accounts,
       coalesce(sum(new_users-churned_users) over
           (order by report_date rows between unbounded preceding and 1 preceding),0) as opening_accounts,
       opening_churned
from daily
