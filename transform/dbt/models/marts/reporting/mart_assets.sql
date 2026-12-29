{{ config(tags=['reporting']) }}

-- Binance assets
select
  'Asset' as type,
  'Binance' as platform_name,
  case when upper(asset) in ('USDT', 'USDC', 'FDUSD', 'USDE') then 'Stablecoins' else 'Crypto' end as category,
  null as description,
  total as amount_currency,
  asset as currency,
  null::decimal(18,2) as amount_rub,
  amount_usd,
  null::decimal(10,2) as apy_pct,
  'finance-analytics-pipeline' as source,
  null as comments
from
  {{ ref('mart_load_binance_assets') }}

union all

-- Telegram assets
select
  'Asset' as type,
  'Walt' as platform_name,
  case
    when upper(asset_short_name) in ('USDT', 'USDC', 'FDUSD', 'USDE') then 'Stablecoins'
    when asset_short_name = 'XAUT' then 'Gold'
    when ends_with(asset_short_name, 'x') then 'Stocks'
    else 'Crypto'
  end as category,
  null as description,
  balance as amount_currency,
  asset_short_name as currency,
  null::decimal(18,2) as amount_rub,
  value_usd as amount_usd,
  null::decimal(10,2) as apy_pct,
  'finance-analytics-pipeline' as source,
  null as comments
from
  {{ ref('mart_load_telegram_assets') }}

union all

-- Bybit assets (aggregated by coin across account types)
select
  'Asset' as type,
  'Bybit' as platform_name,
  case when upper(coin) in ('USDT', 'USDC', 'FDUSD', 'USDE') then 'Stablecoins' else 'Crypto' end as category,
  null as description,
  sum(equity) as amount_currency,
  coin as currency,
  null::decimal(18,2) as amount_rub,
  sum(usd_value) as amount_usd,
  null::decimal(10,2) as apy_pct,
  'finance-analytics-pipeline' as source,
  null as comments
from
  {{ ref('mart_load_bybit_assets') }}
group by coin

union all

-- Telegram Earn (Staking/APY accounts)
select
  'Asset' as type,
  'Walt APY' as platform_name,
  case when upper(asset) in ('USDT', 'USDC', 'FDUSD', 'USDE') then 'Stablecoins' else 'Crypto' end as category,
  null as description,
  wallet_balance as amount_currency,
  asset as currency,
  null::decimal(18,2) as amount_rub,
  coalesce(amount_usd, 0) + coalesce(total_yield_usd, 0) as amount_usd,
  cast(apy_pct as decimal(10,2)) as apy_pct,
  'finance-analytics-pipeline' as source,
  'Yield earned: $' || cast(total_yield_usd as varchar) as comments
from
  {{ ref('mart_load_telegram_earn') }}

union all

-- Bybit Earn (Staking/APY accounts)
select
  'Asset' as type,
  'Bybit' as platform_name,
  case when upper(asset) in ('USDT', 'USDC', 'FDUSD', 'USDE') then 'Stablecoins' else 'Crypto' end as category,
  'Bybit - ' || asset || ' Earn' as description,
  wallet_balance as amount_currency,
  asset as currency,
  null::decimal(18,2) as amount_rub,
  coalesce(amount_usd, 0) + coalesce(total_yield_usd, 0) as amount_usd,
  cast(apy as decimal(10,2)) as apy_pct,
  'finance-analytics-pipeline' as source,
  'Yield earned: $' || cast(total_yield_usd as varchar) as comments
from
  {{ ref('mart_load_bybit_earn') }}

-- Keep exports available in warehouses that have never ingested T-Invest.
{% set accounts = ref('mart_load_t_invest_accounts') %}
{% set positions = ref('mart_load_t_invest_positions') %}
{% if execute and adapter.get_relation(database=accounts.database, schema=accounts.schema, identifier=accounts.identifier) %}
union all

-- Report the managed money market account at the broker's published balance.
select
  'Asset', 'T-Invest',
  'Bank Earn', 'Счёт под ключ · Фонд денежного рынка',
  total_rub::double, 'RUB', total_rub::decimal(18,2),
  null::double,
  null::decimal(10,2),
  'finance-analytics-pipeline',
  'Деньги вложены в паи ПИФа TRES. Фонд даёт деньги в долг на короткие сроки, а его доходность обычно следует за ключевой ставкой.'
from {{ accounts }}
where is_current and account_status = 'ACCOUNT_STATUS_OPEN' and is_tres

union all

-- Quantity is in individual securities or cash units. Bond quotes exclude accrued interest.
select
  'Asset', 'T-Invest',
  case p.instrument_type
    when 'share' then 'Stocks'
    when 'bond' then 'Bonds'
    when 'etf' then 'Funds'
    when 'currency' then 'Other'
    else 'Other Investments'
  end,
  case when p.ticker = 'RUB000UTSTOM' then 'Брокерский счёт · Рубли'
       else coalesce(p.instrument_name, p.ticker, p.figi) end,
  p.quantity::double,
  case when p.ticker = 'RUB000UTSTOM' then 'RUB' else coalesce(nullif(p.ticker, ''), p.figi) end,
  case when p.currency = 'RUB' then
    (p.quantity * (p.current_price + p.accrued_coupon))::decimal(18,2)
  end,
  null::double,
  null::decimal(10,2),
  'finance-analytics-pipeline',
  case p.instrument_type
    when 'bond' then 'Облигации · В стоимость включён НКД ' ||
      cast((p.accrued_coupon * p.quantity)::decimal(18,2) as varchar) || ' ₽'
    when 'share' then 'Акции'
    when 'etf' then 'Паи фонда'
    when 'currency' then 'Денежный остаток'
    else p.instrument_type
  end
from {{ positions }} p
join {{ accounts }} a using (account_id, snapshot_at)
where a.is_current and a.account_status = 'ACCOUNT_STATUS_OPEN' and not a.is_tres
  and p.quantity <> 0
{% endif %}
