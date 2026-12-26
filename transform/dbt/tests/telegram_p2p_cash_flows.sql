-- EXCEPT ALL catches missing and duplicate legs even at shared timestamps.
with trades as (
  select
    completed_at_utc + interval '3 hours' as transacted_at,
    case upper(role) when 'BUYER' then 1 when 'SELLER' then -1 end as direction,
    crypto_currency, net_crypto_amt, fiat_currency, fiat_amt, price
  from {{ ref('mart_load_telegram_p2p_trades') }}
),
expected as (
  select transacted_at, crypto_currency as currency, direction * net_crypto_amt as amount,
    null::double as amount_rub, null::double as amount_usd,
    case when fiat_currency = 'RUB' then price end as executed_rate_rub,
    case when fiat_currency = 'USD' then price end as executed_rate_usd
  from trades
  union all
  select transacted_at, fiat_currency, -direction * fiat_amt,
    case when fiat_currency = 'RUB' then -direction * fiat_amt end,
    case when fiat_currency = 'USD' then -direction * fiat_amt end,
    case when fiat_currency = 'RUB' then price end,
    case when fiat_currency = 'USD' then price end
  from trades
),
actual as (
  select transacted_at, currency, amount_currency, amount_rub, amount_usd,
    executed_rate_rub, executed_rate_usd
  from {{ ref('imart_bind_transactions') }}
  where platform_name = 'Telegram' and category = 'P2P Trade'
)
(select * from expected except all select * from actual)
union all
(select * from actual except all select * from expected)
