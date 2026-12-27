-- Compare multisets so duplicate rows and identical receipt amounts remain visible.
with expected as (
  select t.transacted_at, t.platform_name,
    t.amount_currency * r.rate_rub as amount_rub,
    t.amount_currency * r.rate_usd as amount_usd
  from {{ ref('imart_bind_transaction_legs') }} t
  join {{ source('valuation', 'dim_exchange_rate') }} r
    on r.rate_dt = t.transacted_at::date and r.currency_cd = t.currency
), actual as (
  select transacted_at, platform_name, amount_rub, amount_usd
  from {{ ref('imart_bind_transactions') }}
)
(select * from expected except all select * from actual)
union all
(select * from actual except all select * from expected)
