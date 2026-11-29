select
    city,
    zone,
    date_trunc('hour', created_at) as hour_start,
    count(*) as orders_created,
    count_if(order_status = 'cancelled') as cancelled_orders,
    round(avg(distance_km), 2) as avg_distance_km,
    round(sum(order_value), 2) as gross_order_value
from {{ ref('fct_orders') }}
group by 1, 2, 3
