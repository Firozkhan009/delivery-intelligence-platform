with fct as (
    select count(*) as order_count from {{ ref('fct_orders') }}
),
created as (
    select count(distinct order_id) as created_count
    from {{ ref('stg_order_events') }}
    where event_type = 'order_created'
)
select order_count, created_count
from fct, created
where order_count <> created_count
