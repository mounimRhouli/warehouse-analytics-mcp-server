-- Explicit demo fixtures. Stable IDs make retries safe and preserve existing records.
insert into raw.users(user_id,email,plan,created_at)
select md5('warehouse-demo-user-' || i)::uuid, 'warehouse-demo-' || i || '@example.invalid',
       (array['free','starter','pro','enterprise'])[1+i%4], current_date - (89-i)
from generate_series(0,89) i on conflict (user_id) do nothing;

insert into raw.orders(order_id,user_id,amount_eur,status,product_sku,created_at)
select md5('warehouse-demo-order-' || user_id)::uuid,user_id,29,
       case when row_number() over (order by created_at) % 11=0 then 'refunded' else 'completed' end,
       'demo-monthly',created_at
from raw.users where user_id in (select md5('warehouse-demo-user-' || i)::uuid from generate_series(0,89) i)
on conflict (order_id) do nothing;

insert into raw.events(event_id,user_id,session_id,event_name,occurred_at)
select md5('warehouse-demo-event-' || o.order_id)::uuid,o.user_id,'demo-session','page_view',o.created_at
from raw.orders o where o.order_id=md5('warehouse-demo-order-' || o.user_id)::uuid
on conflict (event_id) do nothing;

insert into raw.feature_usage(usage_id,user_id,feature_name,recorded_date)
select md5('warehouse-demo-feature-' || e.event_id)::uuid,e.user_id,'reports',(e.occurred_at at time zone 'UTC')::date
from raw.events e where e.event_id=md5('warehouse-demo-event-' || md5('warehouse-demo-order-' || e.user_id)::uuid)::uuid
on conflict (usage_id) do nothing;
