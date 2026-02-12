{{ config(materialized='table') }}

with products as (
    select
        product_id,
        name,
        price
    from {{ source('staging', 'products') }}
),

inventory as (
    select
        product_id,
        stock_quantity,
        updated_at
    from {{ source('staging', 'inventory') }}
)

select
    p.product_id,
    p.name,
    p.price,
    i.stock_quantity,
    i.updated_at
from products p
left join inventory i
    on p.product_id = i.product_id
