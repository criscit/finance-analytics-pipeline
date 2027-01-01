{{ config(tags=['reporting']) }}

with native as (
  select *,
    case when category in ('Investment Trade', 'Spot Trade', 'Convert', 'Exchange', 'P2P Trade')
           then 'trade'
         when category in ('Investment Transfer', 'Earn Topup', 'Earn Withdrawal',
                           'Transfer In', 'Transfer Out', 'Deposit', 'Withdrawal')
           then 'transfer'
         when category = 'Fee' then 'fee'
         when category = 'Tax' then 'tax'
         when category in ('Income', 'Yield') then 'income'
         when amount_currency < 0 then 'outflow'
         when amount_currency > 0 then 'inflow'
         else 'neutral' end as cash_flow_role
  from {{ ref('mart_native_movements') }}
), classified as (
  {{ classify_movements('native', ref('transaction_overrides'),
                        ref('transaction_rules'), ref('dim_transaction_category'),
                        ref('seed_map_transaction_category'), ref('transaction_rule_matches')) }}
)
select t.*,
       case when t.currency = 'RUB' then t.amount_currency
            else t.amount_currency * fx.rate_rub end::double as amount_rub,
       case when t.currency = 'USD' then t.amount_currency
            else t.amount_currency * fx.rate_usd end::double as amount_usd
from classified t
left join {{ source('valuation', 'dim_exchange_rate') }} fx
  on fx.rate_dt = t.transacted_at::date and fx.currency_cd = t.currency
