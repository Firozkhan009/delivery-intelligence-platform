-- One row per order. order_value is recovered from later events when the
-- order_created event had it nulled.
with events as (
    select * from {{ ref('stg_order_events') }}
),

orders as (
    select
        order_id,
        max(customer_id)    as customer_id,
        max(restaurant_id)  as restaurant_id,
        max(courier_id)     as courier_id,
        max(city)           as city,
        max(zone)           as zone,
        max(cuisine)        as cuisine,
        max(items_count)    as items_count,
        max(order_value)    as order_value,
        max(currency)       as currency,
        max(payment_method) as payment_method,
        max(distance_km)    as distance_km,
        max(iff(event_type = 'order_created',       event_time, null)) as created_at,
        max(iff(event_type = 'restaurant_accepted', event_time, null)) as accepted_at,
        max(iff(event_type = 'courier_assigned',    event_time, null)) as assigned_at,
        max(iff(event_type = 'order_picked_up',     event_time, null)) as picked_up_at,
        max(iff(event_type = 'order_delivered',     event_time, null)) as delivered_at,
        max(iff(event_type = 'order_cancelled',     event_time, null)) as cancelled_at
    from events
    group by order_id
)

select
    *,
    case
        when delivered_at is not null then 'delivered'
        when cancelled_at is not null then 'cancelled'
        else 'in_progress'
    end as order_status,
    datediff('second', accepted_at, picked_up_at) / 60.0  as prep_minutes,
    datediff('second', picked_up_at, delivered_at) / 60.0 as delivery_minutes,
    datediff('second', created_at, delivered_at) / 60.0   as total_minutes
from orders
