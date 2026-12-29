select
  snapshot_at, account_id, account_type, account_status, opened_at, is_current,
  {{ t_invest_amount('portfolio.totalAmountPortfolio') }} as total_rub,
  account_type = 'ACCOUNT_TYPE_INVEST_FUND' and exists (
    select 1 from {{ ref('mart_load_t_invest_positions') }} p
    where p.account_id = a.account_id and p.snapshot_at = a.snapshot_at
      and p.ticker = 'TRES' and p.quantity > 0
  ) as is_tres
from {{ ref('core_load_t_invest') }} a
