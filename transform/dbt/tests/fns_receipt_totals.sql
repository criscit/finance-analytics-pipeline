select receipt_bk
from {{ ref('mart_load_fns_items') }}
group by receipt_bk
having sum(item_amt_rub) <> max(receipt_total_rub)
    or count(distinct receipt_total_rub) <> 1
    or min(receipt_dttm) < timestamp '2026-01-01'
    or count(*) <> max(line_no)
    or countif(payment_stage <> 'full_settlement' and settled_item_amt_rub is not null) > 0
    or countif(payment_stage = 'full_settlement' and operation_cd in (1, 2)
                and settled_item_amt_rub is distinct from
                  (case when operation_cd = 1 then -item_amt_rub else item_amt_rub end)) > 0
