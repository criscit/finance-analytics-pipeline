{{ config(materialized='ephemeral') }}

-- A complete account statement takes priority over overlapping API activity.
with source_rows as (
  select *, utc_time + interval '3 hours' as local_time,
    case when operation in ('Buy','Sell','Fee') then 'spot' else operation end as family
  from {{ source('binance_statement','binance_transaction_history') }}
)
select * exclude (family)
from source_rows
qualify user_id <> 'API' or not bool_or(user_id <> 'API') over (
  partition by utc_time::date, family
)
