with expanded as (
  select snapshot_at, account_id, is_current, unnest(portfolio.positions::json[]) as pos
  from {{ ref('core_load_t_invest') }}
), names as (
  select instrument_uid, arg_max(instrument_name, transacted_at_utc) as instrument_name
  from {{ ref('mart_load_t_invest_operations') }}
  where operation_type in ('OPERATION_TYPE_BUY', 'OPERATION_TYPE_SELL')
    and nullif(instrument_uid, '') is not null and nullif(instrument_name, '') is not null
  group by instrument_uid
)
select
  snapshot_at, account_id, is_current,
  pos->>'instrumentUid' as instrument_uid,
  names.instrument_name,
  pos->>'instrumentType' as instrument_type,
  pos->>'ticker' as ticker,
  pos->>'figi' as figi,
  {{ t_invest_amount('pos.quantity') }} as quantity,
  {{ t_invest_amount('pos.currentPrice') }} as current_price,
  coalesce({{ t_invest_amount('pos.currentNkd') }}, 0) as accrued_coupon,
  upper(pos.currentPrice->>'currency') as currency,
  {{ t_invest_amount('pos.averagePositionPrice') }} as average_price,
  {{ t_invest_amount('pos.expectedYield') }} as expected_yield
from expanded
left join names on names.instrument_uid = (pos->>'instrumentUid')
