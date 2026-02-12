{{ config(
    materialized='incremental',
    unique_key='order_id'
) }}

with orders as (
    select
        order_id,
        user_id,
        product_id,
        order_date,
        amount
    from {{ source('staging', 'orders') }}
)

select
    o.order_id,
    o.user_id,
    o.product_id,
    o.order_date,
    o.amount
from orders o

{% if is_incremental() %}
  where o.order_date >= (select coalesce(max(order_date), '1900-01-01') from {{ this }})
{% endif %}
