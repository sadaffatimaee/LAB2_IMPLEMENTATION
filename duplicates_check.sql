-- models/duplicates_check.sql
{{ config(materialized='table') }}

select
    symbol,
    price_date,
    count(*) as duplicate_count
from {{ ref('stg_raw_prices') }}
group by 1,2
having count(*) > 1
