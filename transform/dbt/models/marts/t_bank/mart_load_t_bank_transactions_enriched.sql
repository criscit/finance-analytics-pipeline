{{ config(materialized='table') }}

with bank as (
  select *, (transacted_at_utc + interval '3 hours')::date as bank_day
  from {{ ref('core_load_t_bank_transactions') }}
  where status_nm = 'OK'
),
items as (
  select * from {{ ref('core_load_fns_items') }}
),
-- Qualify entire receipts before expanding any bank transaction.
receipts as (
  select
    receipt_bk,
    min(bank_description) as bank_description,
    min(receipt_dttm)::date as receipt_day,
    case min(operation_kind)
      when 'purchase' then -min(receipt_total_rub)
      when 'refund' then min(receipt_total_rub)
    end as signed_total
  from items
  group by receipt_bk
  having count(bank_description) = count(*)
    and count(distinct bank_description) = 1
    and count(distinct seller_inn) = 1
    and count(distinct receipt_dttm) = 1
    and count(distinct operation_kind) = 1
    and count(distinct payment_stage) = 1
    and count(distinct receipt_total_rub) = 1
    and count(product_nm) = count(*)
    and min(item_amt_rub) >= 0
    and sum(item_amt_rub) = min(receipt_total_rub)
    and min(receipt_total_rub) > 0
    and (min(payment_stage) = 'full_settlement'
      or (min(operation_kind) = 'refund' and min(payment_stage) = 'full_prepayment'))
),
matches as (
  select b.transaction_bk, r.receipt_bk
  from bank b
  join receipts r on b.description = r.bank_description
    and b.transaction_currency_cd = 'RUB'
    and b.transaction_amt = r.signed_total
    and (b.bank_day = r.receipt_day
      or (r.signed_total > 0 and b.bank_day = r.receipt_day + 1))
  qualify count(*) over (partition by b.transaction_bk) = 1
      and count(*) over (partition by r.receipt_bk) = 1
),
expanded as (
  select
    b.transaction_bk as bank_transaction_bk,
    b.transacted_at_utc, b.category_nm, b.transaction_currency_cd,
    b.description as merchant_nm,
    coalesce(i.product_nm, b.description) as description,
    case when i.receipt_bk is null then b.transaction_amt
         when b.transaction_amt < 0 then -i.item_amt_rub
         else i.item_amt_rub end::decimal(20,2) as transaction_amt,
    b.total_rewards_amt::decimal(20,2) as rewards,
    round(b.total_rewards_amt * i.item_amt_rub / nullif(i.receipt_total_rub, 0), 2)
      ::decimal(20,2) as share,
    row_number() over (partition by b.transaction_bk order by i.item_amt_rub desc, i.line_no) as rn,
    i.receipt_bk, i.receipt_item_bk, i.quantity, i.unit_price_rub
  from bank b
  left join matches m using (transaction_bk)
  left join items i on m.receipt_bk = i.receipt_bk
)
select
  case when receipt_bk is null then bank_transaction_bk
       else md5(bank_transaction_bk || '|' || receipt_item_bk) end as transaction_bk,
  bank_transaction_bk, transacted_at_utc, category_nm, null::varchar as subcategory_nm,
  merchant_nm, description, transaction_amt, transaction_currency_cd,
  -- Assign the rounding remainder to the largest line, breaking ties by fiscal line.
  case when receipt_bk is null then rewards
       when rn = 1 then rewards - coalesce(sum(share) filter (where rn > 1)
         over (partition by bank_transaction_bk), 0)
       else share end::decimal(20,2) as total_rewards_amt,
  receipt_bk, receipt_item_bk, quantity, unit_price_rub,
  case when receipt_bk is not null then 'FNS' end as enrichment_source,
  current_timestamp at time zone 'UTC' as processed_at
from expanded
