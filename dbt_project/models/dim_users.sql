{{ config(materialized='table') }}

select
    user_id,
    created_at,
    email
from {{ source('staging', 'users') }}
 