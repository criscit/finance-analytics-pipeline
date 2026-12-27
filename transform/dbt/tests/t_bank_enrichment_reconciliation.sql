with bank as (
  select transaction_bk, transaction_amt, total_rewards_amt
  from {{ ref('core_load_t_bank_transactions') }}
  where status_nm = 'OK'
),
enriched as (
  select * from {{ ref('mart_load_t_bank_transactions_enriched') }}
),
totals as (
  select bank_transaction_bk, sum(transaction_amt) as amount, sum(total_rewards_amt) as rewards,
    count(*) as lines, count(receipt_bk) as matched, count(distinct receipt_bk) as receipts
  from enriched group by bank_transaction_bk
)
select coalesce(b.transaction_bk, t.bank_transaction_bk) as failed_key
from bank b full join totals t on b.transaction_bk = t.bank_transaction_bk
where b.transaction_bk is null or t.bank_transaction_bk is null
   or t.amount is distinct from b.transaction_amt::decimal(20,2)
   or t.rewards is distinct from b.total_rewards_amt::decimal(20,2)
   or t.receipts > 1 or (t.matched = 0 and t.lines <> 1)
   or (t.matched > 0 and t.lines <> t.matched)
union all
select receipt_bk
from enriched where receipt_bk is not null
group by receipt_bk having count(distinct bank_transaction_bk) > 1
