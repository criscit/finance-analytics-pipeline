{{ config(tags=['reporting']) }}

{% set operations = ref('mart_load_t_invest_operations') %}
{% set accounts = ref('mart_load_t_invest_accounts') %}

with rates as (
  select * from {{ source('valuation', 'dim_exchange_rate') }}
), wallet_legs as (
  -- Older wallet exports truncated the type but retained the full detail text.
  select l.* replace (
    case when category = 'Transfer from' and platform_name = 'Telegram' and exists (
      select 1 from {{ ref('stg_load_telegram_general_transactions') }} s
      where s.raw_payload like 'Transfer from Earn %' and s.status = 'Success'
        and s.transaction_date + s.transaction_time::time = l.transacted_at
        and s.currency_in = l.currency and s.amount_in = l.amount_currency
    ) then 'Earn return' else category end as category)
  from {{ ref('mart_native_movements') }} l
), legs as (
  select platform_name, transacted_at, category, currency, amount_currency,
    regexp_replace(description, ' - (Sold|Bought|From|To|Fiat|Crypto)$', '') as trade_key
  from wallet_legs
  where platform_name in ('Telegram', 'Binance', 'Bybit')
    and category in ('Spot Trade', 'Exchange', 'Convert', 'P2P Trade', 'Fiat Payment',
                     'Yield', 'Bonus', 'Payout from', 'Fee', 'Deposit', 'Withdrawal', 'Withdraw',
                     'Transfer from', 'Sent', 'Gift from', 'ANTx Allocation', 'Pre-order ANTx')
  union all
  -- Bybit's regular spending report contains only the crypto side.
  select 'Bybit', executed_at_utc + interval '3 hours', 'P2P Trade', fiat_currency,
    case upper(type) when 'BUY' then -fiat_amt when 'SELL' then fiat_amt end,
    type || ' ' || qty || ' crypto for ' || amount
  from {{ ref('mart_load_bybit_p2p_trades') }}
), allocation as (
  -- A single subscription with a partial refund and one token allocation.
  select -sum(amount_currency) as paid
  from legs where category = 'Pre-order ANTx' and currency = 'USDT'
  having count(*) = 2 and min(amount_currency) < 0 and max(amount_currency) > 0
    and sum(amount_currency) < 0
    and (select count(*) from legs where category = 'ANTx Allocation') = 1
), earn as (
  select currency, transacted_at,
    case when currency = 'TON' then 'GRAM' else currency end as instrument,
    sum(case when category = 'Earn return' then -amount_currency else amount_currency end) as movement
  from wallet_legs
  where platform_name = 'Telegram' and category in ('Earn Topup','Earn Withdrawal','Earn return')
  group by currency, transacted_at
), running as (
  select *, sum(movement) over history as principal,
    first_value(movement) over history > 0 as known_start,
    min(transacted_at) over history as first_return, row_number() over history as seq
  from earn window history as (partition by instrument order by transacted_at, currency)
), rewards as (
  select *, greatest(0, least(0, coalesce(min(principal) over (
    partition by instrument order by seq rows between unbounded preceding and 1 preceding
  ),0)) - principal) as reward
  from running r
  -- Wallet paid TON campaign rewards in Gold and Stellar alongside returned TON.
  where known_start or exists (
    select 1 from earn t where t.currency = 'TON' and t.movement < 0
      and t.transacted_at = first_return and (
        (r.currency = 'XAUT' and first_return::date = date '2025-08-23') or
        (r.currency = 'XLM' and first_return::date = date '2025-09-07')
      )
  )
), telegram_fees as (
  -- Telegram reports net received units and the fee in the received asset.
  select transacted_at_utc + interval '3 hours' as transacted_at,
    currency_in as currency, sum(fee_amt) as fee_units
  from {{ ref('mart_load_telegram_general_transactions') }}
  where transaction_type = 'Exchange' and fee_currency = currency_in and fee_amt > 0
  group by 1, 2
), net as (
  select l.*, case when category = 'Exchange' and amount_currency > 0
    then coalesce(fee_units,0) else 0 end as included_fee
  from legs l left join telegram_fees f using (transacted_at, currency)
  where not (platform_name = 'Telegram' and category = 'Fee' and fee_units is not null
    and abs(amount_currency + fee_units) < 1e-12)
), priced as (
  select l.*, abs(amount_currency) * r.rate_rub as value_rub,
    currency in ('RUB','USD','KGS') as fiat,
    currency in ('USDT','USDC','FDUSD','USDe') as stable
  from net l left join rates r on r.rate_dt = l.transacted_at::date and r.currency_cd = l.currency
), paired as (
  select *, count(*) over trade as n,
    first_value(value_rub) over trade as consideration,
    first_value(fiat) over trade as paid_in_fiat
  from priced
  window trade as (partition by platform_name, transacted_at, category, trade_key
    order by fiat desc, stable desc, amount_currency asc, currency
    rows between unbounded preceding and unbounded following)
), crypto as (
  select 'Crypto' as portfolio, case when currency = 'TON' then 'GRAM' else currency end as instrument, transacted_at, trade_key as event_id,
    category as kind, amount_currency as units,
    case when category in ('Yield','Gift from','Bonus','Payout from','Fee') then value_rub
         when category = 'ANTx Allocation' then (select paid from allocation) *
           (select rate_rub from rates where currency_cd = 'USD' and rate_dt = paired.transacted_at::date)
         when category in ('Spot Trade','Exchange','Convert','P2P Trade','Fiat Payment')
              and n = 2 then consideration * abs(amount_currency) /
                nullif(abs(amount_currency) + included_fee,0) end as gross_rub,
    case when category in ('Yield','Gift from','Bonus','Payout from') then value_rub else 0 end as income_rub,
    case when category = 'Fee' then value_rub when included_fee > 0 then
      consideration * included_fee / (amount_currency + included_fee) else 0 end as fees_rub,
    0 as taxes_rub, not paid_in_fiat as estimated
  from paired
  where not fiat and category not in ('Deposit','Withdrawal','Withdraw','Transfer from','Sent')
), transfers as (
  -- Pool exchanges. Equal opposite transfers preserve the original FIFO lots.
  select 'Crypto', case when currency = 'TON' then 'GRAM' else currency end, min(transacted_at), 'net transfers', 'Unmatched transfer',
    sum(amount_currency order by amount_currency), null::double, 0, 0, 0, true
  from priced where category in ('Deposit','Withdrawal','Withdraw','Transfer from','Sent')
    and not fiat
  group by 2 having abs(sum(amount_currency order by amount_currency)) > 1e-12
)
select * from crypto
union all select * from {{ ref('mart_binance_adjustments') }}
union all select * from transfers
union all
select 'Crypto', instrument, transacted_at, 'Earn', 'Yield', reward,
  reward * rate_rub, reward * rate_rub, 0, 0, true
from rewards left join rates on currency_cd = currency and rate_dt = transacted_at::date
where reward > 1e-10
union all
select 'Manual FX', t.currency_cd, trade_dt::timestamp, trade_id, 'Exchange', units,
  abs(units) * coalesce(price_rub, r.rate_rub), 0, fee_rub, 0, price_rub is null
from {{ source('valuation', 'manual_fx_transactions') }} t
left join rates r on r.currency_cd = t.currency_cd and r.rate_dt = t.trade_dt
{% if execute and adapter.get_relation(database=operations.database, schema=operations.schema, identifier=operations.identifier) %}
union all
select 'T-Invest',
  case when managed.account_id is not null then 'TRES'
       else coalesce(nullif(ticker,''),nullif(instrument_uid,''),'Unallocated') end,
  transacted_at_utc + interval '3 hours', operation_bk, operation_type,
  case operation_type when 'OPERATION_TYPE_BUY' then quantity_done
       when 'OPERATION_TYPE_SELL' then -quantity_done else 0 end,
  case when currency = 'RUB' then abs(payment) end,
  case when operation_type in ('OPERATION_TYPE_COUPON','OPERATION_TYPE_DIVIDEND')
       then payment else 0 end,
  case when operation_type = 'OPERATION_TYPE_BROKER_FEE' then -payment else 0 end,
  case when operation_type like '%TAX%' then -payment else 0 end, false
from {{ operations }} o
left join (select distinct account_id from {{ accounts }} where is_tres) managed using (account_id)
where operation_type in ('OPERATION_TYPE_BUY','OPERATION_TYPE_SELL','OPERATION_TYPE_COUPON',
                         'OPERATION_TYPE_DIVIDEND','OPERATION_TYPE_BROKER_FEE')
   or operation_type like '%TAX%'
{% endif %}
