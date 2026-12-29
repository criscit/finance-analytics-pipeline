{{ config(tags=['reporting']) }}

{% set operations = ref('mart_load_t_invest_operations') %}
with ordered as (
  select e.*, fx.rate_rub as usd_rub,
    {% if execute and adapter.get_relation(database=operations.database, schema=operations.schema, identifier=operations.identifier) %}
    nullif(op.price,0) as broker_price,
    {% else %}
    null::double as broker_price,
    {% endif %}
    row_number() over history as seq,
    sum(units) over history as balance,
    sum(greatest(units,0)) over history as bought,
    sum(greatest(-units,0)) over history as sold,
    bool_or(units is null or gross_rub is null) over history as unknown_basis,
    bool_or(fx.rate_rub is null) over history as missing_fx
  from {{ ref('mart_pnl_movements') }} e
  {% if execute and adapter.get_relation(database=operations.database, schema=operations.schema, identifier=operations.identifier) %}
  left join (select operation_bk, price from {{ operations }} where currency = 'RUB') op
    on e.portfolio = 'T-Invest' and e.event_id = op.operation_bk
  {% endif %}
  left join {{ source('valuation','dim_exchange_rate') }} fx
    on fx.rate_dt = transacted_at::date and fx.currency_cd = 'USD'
  window history as (partition by portfolio, instrument order by transacted_at,
    case when portfolio = 'Crypto' and units > 0 then 0 else 1 end,
    event_id, units desc, gross_rub rows unbounded preceding)
), matched as (
  -- Intersect each sale's unit range with earlier FIFO purchase lots.
  select s.portfolio, s.instrument, s.seq,
    (least(b.bought, s.sold) - greatest(b.bought-b.units, s.sold+s.units))
      * b.gross_rub / b.units as basis_rub,
    b.usd_rub, b.seq as purchase_seq
  from ordered s join ordered b using (portfolio, instrument)
  where s.units < 0 and b.units > 0 and b.seq < s.seq
    and b.bought > s.sold+s.units and b.bought-b.units < s.sold
), costs as (
  select portfolio, instrument, seq, sum(basis_rub order by purchase_seq) as disposed_rub,
    sum(basis_rub / usd_rub order by purchase_seq) as disposed_usd
  from matched group by all
), valued as (
  select o.*, min(balance) over (partition by portfolio, instrument order by seq) as min_balance,
    case when units < 0 then gross_rub else 0 end + income_rub - fees_rub - taxes_rub as net_rub,
    case when units > 0 then gross_rub else 0 end as purchase_rub,
    coalesce(disposed_rub,0) as cost_rub, coalesce(disposed_usd,0) as cost_usd
  from ordered o left join costs using (portfolio, instrument, seq)
), events as (
  select portfolio, instrument, transacted_at, event_id, seq, kind as event_type,
    case when kind in ('Spot Trade','Exchange','Convert','P2P Trade','Fiat Payment',
                       'OPERATION_TYPE_BUY','OPERATION_TYPE_SELL','ANTx Allocation')
      then case when units > 0 then 'Buy' else 'Sell' end
      when kind in ('Yield','Gift from','Bonus','Payout from','OPERATION_TYPE_COUPON','OPERATION_TYPE_DIVIDEND') then 'Income'
      when kind in ('Fee','OPERATION_TYPE_BROKER_FEE') then 'Fee'
      when kind like '%TAX%' then 'Tax' else 'Other' end as side,
    units as quantity, balance, estimated, usd_rub,
    {% for c in ['rub','usd'] %}
    {% set scale = '1' if c == 'rub' else 'usd_rub' %}
    gross_rub / {{ scale }} as gross_amount_{{ c }},
    case when side in ('Buy','Sell') then coalesce(broker_price,gross_rub / nullif(abs(units),0)) / {{ scale }} end as execution_price_{{ c }},
    income_rub / {{ scale }} as income_{{ c }},
    fees_rub / {{ scale }} as fees_{{ c }},
    taxes_rub / {{ scale }} as taxes_{{ c }},
    case when not unknown_basis and min_balance >= -1e-10
      {% if c == 'usd' %}and not missing_fx{% endif %}
      then net_rub / {{ scale }} - cost_{{ c }} end as realized_pnl_{{ c }},
    purchase_rub / {{ scale }} - cost_{{ c }} as cost_change_{{ c }}
    {% if not loop.last %},{% endif %}
    {% endfor %}
  from valued
), marks as (
  select currency_cd, rate_dt, rate_rub
  from {{ source('valuation','dim_exchange_rate') }}
  where rate_dt <= current_date
  qualify row_number() over (partition by currency_cd order by rate_dt desc) = 1
), earn as (
  select asset, sum(total_yield_usd) as included_yield_usd
  from (
    select asset, total_yield_usd from {{ ref('mart_load_bybit_earn') }}
    union all
    select asset, total_yield_usd from {{ ref('mart_load_telegram_earn') }}
  ) group by asset
), bybit as (
  select coin, count(distinct account_type) as accounts, sum(equity) as quantity
  from {{ ref('mart_load_bybit_assets') }}
  where equity > 0 and coin='BTC' group by coin
), open_earn as (
  -- A first deposit still held in Earn has no realized withdrawal date.
  select currency, sum(amount_currency) as principal
  from {{ ref('mart_native_movements') }}
  where platform_name='Telegram' and category in ('Earn Topup','Earn Withdrawal')
  group by currency having min(amount_currency)>0
), broker as (
  {% set positions = ref('mart_load_t_invest_positions') %}
  {% set accounts = ref('mart_load_t_invest_accounts') %}
  {% if execute and adapter.get_relation(database=positions.database, schema=positions.schema, identifier=positions.identifier) %}
  select p.ticker, sum(p.quantity * p.average_price) as share_cost_rub
  from {{ positions }} p
  where p.is_current and p.instrument_type = 'share' and p.currency = 'RUB'
  group by p.ticker
), managed as (
  with payments as (
    select sum(payment) as net_rub from {{ operations }}
    where account_id in (select account_id from {{ accounts }} where is_tres)
  )
  select sum(p.quantity) filter (where p.ticker = 'TRES') as fund_units,
    sum(case when p.ticker = 'RUB000UTSTOM' then p.quantity else 0 end) as fund_cash_rub,
    (select net_rub from payments) as net_rub
  from {{ positions }} p join {{ accounts }} a using (account_id, snapshot_at)
  where p.is_current and a.is_tres and a.account_status = 'ACCOUNT_STATUS_OPEN'
  {% else %}
  select null::varchar as ticker, null::double as share_cost_rub
), managed as (
  select null::double as fund_units, null::double as fund_cash_rub, null::double as net_rub
  {% endif %}
)
-- Supply only the snapshot inputs absent from the Sheets asset rows.
select e.* exclude (latest),
  case when latest then usd.rate_rub end as current_usd_rub,
  fx.rate_rub as current_fx_rub, b.share_cost_rub, m.fund_units, m.fund_cash_rub,
  round(m.fund_cash_rub - m.net_rub, 2) as cash_difference_rub,
  earn.included_yield_usd,
  bybit.accounts as bybit_accounts, bybit.quantity as bybit_quantity,
  case when w.apy_pct>0 and w.total_yield_usd>0 and w.wallet_balance>o.principal
    and abs(e.balance-o.principal)<1e-10 then w.wallet_balance-o.principal end as open_earn_units
from (
  select *, seq = max(seq) over (partition by portfolio, instrument) as latest from events
) e
left join marks usd on usd.currency_cd = 'USD'
left join marks fx on latest and portfolio = 'Manual FX'
  and instrument = fx.currency_cd and fx.rate_dt = current_date
left join broker b on latest and portfolio = 'T-Invest' and instrument = b.ticker
left join managed m on latest and portfolio = 'T-Invest' and instrument = 'TRES'
left join earn on latest and portfolio = 'Crypto' and instrument = earn.asset
left join bybit on latest and portfolio='Crypto' and instrument=bybit.coin
left join open_earn o on latest and portfolio='Crypto' and instrument=o.currency
left join {{ ref('mart_load_telegram_earn') }} w on o.currency=w.asset
