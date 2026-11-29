select order_id
from {{ ref('fct_orders') }}
where accepted_at < created_at
   or assigned_at < accepted_at
   or picked_up_at < assigned_at
   or delivered_at < picked_up_at
