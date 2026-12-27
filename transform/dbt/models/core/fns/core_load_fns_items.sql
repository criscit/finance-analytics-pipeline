with receipts as (
  select
    *,
    fiscal_drive_no || ':' || fiscal_document_no as receipt_bk,
    case operation_cd
      when 1 then 'purchase'
      when 2 then 'refund'
      when 3 then 'expense'
      when 4 then 'expense_refund'
      else 'unknown'
    end as operation_kind,
    case payment_type_cd
      when 1 then 'full_prepayment'
      when 2 then 'partial_prepayment'
      when 3 then 'advance'
      when 4 then 'full_settlement'
      when 5 then 'partial_settlement_credit'
      when 6 then 'credit'
      when 7 then 'credit_payment'
      else 'unknown'
    end as payment_stage
  from {{ ref('stg_load_fns_items') }}
)
select
  *,
  receipt_bk || ':' || line_no::varchar as receipt_item_bk
from receipts
