select
    city,
    created_at::date as order_date,
    currency,
    count(*) as orders,
    count_if(order_status = 'delivered') as delivered_orders,
    count_if(order_status = 'cancelled') as cancelled_orders,
    round(count_if(order_status = 'cancelled') / count(*), 4) as cancel_rate,
    round(avg(total_minutes), 2) as avg_total_minutes,
    round(sum(order_value), 2) as gross_order_value
from {{ ref('fct_orders') }}
group by 1, 2, 3
