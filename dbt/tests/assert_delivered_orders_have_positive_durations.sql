select order_id
from {{ ref('fct_orders') }}
where order_status = 'delivered'
  and (prep_minutes <= 0 or delivery_minutes <= 0 or total_minutes <= 0)
