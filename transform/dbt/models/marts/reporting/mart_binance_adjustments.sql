{{ config(materialized='ephemeral') }}

-- Orders, Convert and P2P already contribute both sides of each trade.
-- Only include movements missing from those sources.
with history as (
  select * from {{ ref('mart_binance_statement') }}
), swaps as (
  -- The account snapshot covers Spot only. Recovery and distribution post hours apart.
  select user_id, account, utc_time::date as trade_day,
    max(local_time) filter (where operation='Token Swap - Distribution') as credited,
    sum(amount) filter (where coin='FDUSD') as received,
    -sum(amount) filter (where coin='RUB') as paid
  from history
  where account='Spot' and operation in ('Asset Recovery','Token Swap - Distribution')
  group by all
  having count(*)=2
    and count(*) filter (where operation='Asset Recovery' and coin='RUB' and amount<0)=1
    and count(*) filter (where operation='Token Swap - Distribution' and coin='FDUSD' and amount>0)=1
), rub_sales as (
  select user_id, utc_time, account, min(coin) as sold_asset
  from history where operation = 'Sell' and coin <> 'RUB'
  group by all having count(distinct coin) = 1
), priced as (
  select h.*, r.rate_rub * abs(h.amount) as value_rub,
    concat_ws('/', h.operation, h.coin, h.amount, h.occurrence) as event_id
  from history h left join {{ source('valuation','dim_exchange_rate') }} r
    on r.rate_dt = h.local_time::date and r.currency_cd = h.coin
), dust as (
  -- Binance can post net BNB one second after debiting several small balances.
  select *, lag(utc_time) over (partition by user_id,account order by utc_time) as previous_at
  from priced where operation = 'Small Assets Exchange BNB'
), batches as (
  select *, sum(case when utc_time - previous_at > interval '1 second' then 1 else 0 end)
    over (partition by user_id,account order by utc_time) as batch
  from dust
), conversions as (
  select *, sum(value_rub) filter (where amount > 0) over grp as received,
    sum(value_rub) filter (where amount < 0) over grp as surrendered,
    count(*) filter (where value_rub is null) over grp as missing
  from batches window grp as (partition by user_id,account,batch)
)
select 'Crypto' as portfolio, case when coin = 'RUB' then sold_asset else coin end as instrument,
  local_time as transacted_at, event_id,
  case when operation='Fee' then 'Fee' else 'Bonus' end as kind,
  case when coin='RUB' then 0 else amount end as units, value_rub as gross_rub,
  case when operation <> 'Fee' then value_rub else 0 end as income_rub,
  case when operation = 'Fee' then value_rub else 0 end as fees_rub,
  0 as taxes_rub, coin <> 'RUB' as estimated
from priced left join rub_sales using (user_id, utc_time, account)
where (operation='Fee' and amount < 0 and (coin <> 'RUB' or sold_asset is not null))
   or (operation in ('Cash Voucher Distribution','Campaign Related Reward') and amount > 0)

union all

-- Allocate the actual net BNB proceeds in proportion to daily market values.
select 'Crypto', coin, local_time, event_id, 'Convert', amount,
  case when missing=0 and received>0 and surrendered>0
    then case when amount>0 then value_rub else value_rub * received / surrendered end end,
  0, 0, 0, true
from conversions

union all
select 'Crypto', 'FDUSD', credited, 'RUB recovery', 'Convert', received, paid, 0, 0, 0, true
from swaps
