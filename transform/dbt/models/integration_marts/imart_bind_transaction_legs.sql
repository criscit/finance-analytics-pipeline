{{ config(materialized='view', alias='view_transaction_legs') }}

-- Keep both sides of each exchange in their native units for reconciliation.
-- T Bank transactions (RUB)
select
  transacted_at_utc + interval '3 hours' as transacted_at,
  'T Bank' as platform_name,
  category_nm as category,
  description,
  transaction_amt as amount_currency,
  transaction_currency_cd as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 't_bank', transaction_bk, 'main')) as movement_id
from
  {{ ref('mart_load_t_bank_transactions_enriched') }}

{% set operations = ref('mart_load_t_invest_operations') %}
{% if execute and adapter.get_relation(database=operations.database, schema=operations.schema, identifier=operations.identifier) %}
union all

select
  transacted_at_utc + interval '3 hours' as transacted_at,
  'T-Invest' as platform_name,
  case
    when operation_type in ('OPERATION_TYPE_BUY', 'OPERATION_TYPE_SELL') then 'Investment Trade'
    when operation_type in ('OPERATION_TYPE_INPUT', 'OPERATION_TYPE_OUTPUT') then 'Investment Transfer'
    when operation_type in ('OPERATION_TYPE_DIVIDEND', 'OPERATION_TYPE_COUPON') then 'Income'
    when operation_type = 'OPERATION_TYPE_BROKER_FEE' then 'Fee'
    when operation_type like '%TAX%' then 'Tax'
    else replace(operation_type, 'OPERATION_TYPE_', '')
  end as category,
  coalesce(nullif(description, ''), operation_type) as description,
  payment as amount_currency,
  currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 't_invest', operation_bk, 'main')) as movement_id
from {{ operations }}
{% endif %}

{% for marketplace in ['wb', 'ozon'] %}
union all

select
  transacted_at_utc + interval '3 hours' as transacted_at,
  platform_name,
  operation_kind as category,
  description,
  transaction_amt as amount_currency,
  transaction_currency_cd as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', '{{marketplace}}', transaction_bk, 'main')) as movement_id
from {{ ref('mart_load_' ~ marketplace ~ '_transactions') }}
{% endfor %}

union all

-- BakAi Bank transactions in the statement account currency
select
  transacted_at_utc as transacted_at,
  'BakAi Bank' as platform_name,
  null as category,
  description,
  transaction_amt as amount_currency,
  transaction_currency_cd as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'bakai', transaction_bk, 'main')) as movement_id
from
  {{ ref('mart_load_bakai_transactions') }}

union all

-- Prefer actual fill times to the final completion time of a multi-fill order.
select local_time, 'Binance', 'Spot Trade',
  'Binance fill ' || fill_key || case when amount>0 then ' - Bought' else ' - Sold' end,
  amount::double, coin, null::double,
  md5(concat_ws('|', 'binance_fill', fill_key, local_time, coin)) as movement_id
from (
  select local_time, coin, sum(amount) as amount,
    case when user_id='API' then remark else cast(local_time as varchar) end as fill_key
  from {{ ref('imart_binance_statement') }}
  where operation in ('Buy','Sell')
  group by all
) fills

union all

-- Binance Spot Orders - Sold crypto (what you gave up)
select
  executed_at_utc + interval '3 hours' as transacted_at,
  'Binance' as platform_name,
  'Spot Trade' as category,
  order_side || ' ' || pair || ' @ ' || cast(average_price as varchar) || ' - Sold' as description,
  case
    when order_side = 'BUY' then -1.0 * trading_total  -- When buying, you sell quote currency (USDT)
    when order_side = 'SELL' then -1.0 * executed_amt  -- When selling, you sell base currency (BTC)
  end as amount_currency,
  case
    when order_side = 'BUY' then trading_total_currency  -- Quote currency
    when order_side = 'SELL' then executed_amt_currency  -- Base currency
  end as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'binance_spot', spot_order_bk, 'sold')) as movement_id
from
  {{ ref('mart_load_binance_spot_orders') }}
where not exists (
  select 1 from {{ ref('imart_binance_statement') }} s
  where s.utc_time::date = executed_at_utc::date and s.coin = executed_amt_currency
    and upper(s.operation) = order_side
    and (s.user_id <> 'API' or split_part(s.remark, '-', 1) = pair)
)

union all

-- Binance Spot Orders - Bought crypto (what you received)
select
  executed_at_utc + interval '3 hours' as transacted_at,
  'Binance' as platform_name,
  'Spot Trade' as category,
  order_side || ' ' || pair || ' @ ' || cast(average_price as varchar) || ' - Bought' as description,
  case
    when order_side = 'BUY' then executed_amt  -- When buying, you receive base currency (BTC)
    when order_side = 'SELL' then trading_total  -- When selling, you receive quote currency (USDT)
  end as amount_currency,
  case
    when order_side = 'BUY' then executed_amt_currency  -- Base currency
    when order_side = 'SELL' then trading_total_currency  -- Quote currency
  end as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'binance_spot', spot_order_bk, 'bought')) as movement_id
from
  {{ ref('mart_load_binance_spot_orders') }}
where not exists (
  select 1 from {{ ref('imart_binance_statement') }} s
  where s.utc_time::date = executed_at_utc::date and s.coin = executed_amt_currency
    and upper(s.operation) = order_side
    and (s.user_id <> 'API' or split_part(s.remark, '-', 1) = pair)
)

union all

-- Binance P2P Trades - Fiat side
select
  (created_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Binance' as platform_name,
  'P2P Trade' as category,
  trade_type || ' ' || cast(amount as varchar) || ' ' || asset || ' via ' || pay_method_name || ' - Fiat' as description,
  case
    when trade_type = 'BUY' then -1.0 * total_price  -- When buying crypto, you pay fiat
    when trade_type = 'SELL' then total_price  -- When selling crypto, you receive fiat
  end as amount_currency,
  fiat as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'binance_p2p', p2p_trade_bk, 'fiat')) as movement_id
from
  {{ ref('mart_load_binance_p2p_trades') }}

union all

-- Binance P2P Trades - Crypto side
select
  (created_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Binance' as platform_name,
  'P2P Trade' as category,
  trade_type || ' ' || cast(amount as varchar) || ' ' || asset || ' via ' || pay_method_name || ' - Crypto' as description,
  case
    when trade_type = 'BUY' then amount  -- When buying crypto, you receive crypto
    when trade_type = 'SELL' then -1.0 * amount  -- When selling crypto, you give up crypto
  end as amount_currency,
  asset as currency,
  asset_price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'binance_p2p', p2p_trade_bk, 'crypto')) as movement_id
from
  {{ ref('mart_load_binance_p2p_trades') }}

union all

-- Binance P2P Trades - Fee
select
  (created_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Binance' as platform_name,
  'Fee' as category,
  'P2P trading fee for ' || trade_type || ' ' || asset as description,
  -1.0 * commission as amount_currency,
  asset as currency,
  asset_price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'binance_p2p', p2p_trade_bk, 'fee')) as movement_id
from
  {{ ref('mart_load_binance_p2p_trades') }}
where
  commission > 0

union all

-- Binance Convert Trades - From (what you gave up)
select
  (created_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Binance' as platform_name,
  'Convert' as category,
  'Convert ' || cast(from_amt as varchar) || ' ' || from_asset || ' to ' || cast(to_amt as varchar) || ' ' || to_asset || ' - From' as description,
  -1.0 * from_amt as amount_currency,
  from_asset as currency,
  from_price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'binance_convert', convert_trade_bk, 'from')) as movement_id
from
  {{ ref('mart_load_binance_convert_trades') }}

union all

-- Binance Convert Trades - To (what you received)
select
  (created_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Binance' as platform_name,
  'Convert' as category,
  'Convert ' || cast(from_amt as varchar) || ' ' || from_asset || ' to ' || cast(to_amt as varchar) || ' ' || to_asset || ' - To' as description,
  to_amt as amount_currency,
  to_asset as currency,
  to_price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'binance_convert', convert_trade_bk, 'to')) as movement_id
from
  {{ ref('mart_load_binance_convert_trades') }}

union all

-- Bybit Spot Orders - Sold crypto (what you gave up)
select
  (executed_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Bybit' as platform_name,
  'Spot Trade' as category,
  side || ' ' || symbol || ' @ ' || cast(exec_price as varchar) || ' - Sold' as description,
  case
    when side = 'Buy' then -1.0 * exec_value  -- When buying, you sell quote currency (USDT)
    when side = 'Sell' then -1.0 * exec_qty   -- When selling, you sell base crypto
  end as amount_currency,
  case
    when side = 'Buy' then 'USDT'  -- Quote currency
    when side = 'Sell' then substring(symbol, 1, length(symbol) - 4)  -- Base crypto (remove USDT suffix)
  end as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'bybit_spot', spot_order_bk, 'sold')) as movement_id
from
  {{ ref('mart_load_bybit_spot_orders') }}

union all

-- Bybit Spot Orders - Bought crypto (what you received)
select
  (executed_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Bybit' as platform_name,
  'Spot Trade' as category,
  side || ' ' || symbol || ' @ ' || cast(exec_price as varchar) || ' - Bought' as description,
  case
    when side = 'Buy' then exec_qty  -- When buying, you receive base crypto
    when side = 'Sell' then exec_value  -- When selling, you receive quote currency (USDT)
  end as amount_currency,
  case
    when side = 'Buy' then substring(symbol, 1, length(symbol) - 4)  -- Base crypto
    when side = 'Sell' then 'USDT'  -- Quote currency
  end as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'bybit_spot', spot_order_bk, 'bought')) as movement_id
from
  {{ ref('mart_load_bybit_spot_orders') }}

union all

-- Bybit Spot Orders - Trading Fee
select
  (executed_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Bybit' as platform_name,
  'Fee' as category,
  'Trading fee for ' || side || ' ' || symbol as description,
  -1.0 * (exec_fee + coalesce(extra_fees, 0)) as amount_currency,
  fee_currency as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'bybit_spot', spot_order_bk, 'fee')) as movement_id
from
  {{ ref('mart_load_bybit_spot_orders') }}
where
  (exec_fee + coalesce(extra_fees, 0)) > 0

union all

-- Bybit P2P Trades - Crypto side
select
  executed_at_utc + interval '3 hours' as transacted_at,
  'Bybit' as platform_name,
  'P2P Trade' as category,
  type || ' ' || qty || ' crypto for ' || amount || ' - Crypto' as description,
  case
    when upper(type) = 'BUY' then crypto_amt  -- When buying crypto, you receive crypto
    when upper(type) = 'SELL' then -1.0 * crypto_amt  -- When selling crypto, you give up crypto
  end as amount_currency,
  crypto_currency as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'bybit_p2p', p2p_trade_bk, 'crypto')) as movement_id
from
  {{ ref('mart_load_bybit_p2p_trades') }}

union all

-- Bybit P2P Trades - Fee
select
  executed_at_utc + interval '3 hours' as transacted_at,
  'Bybit' as platform_name,
  'Fee' as category,
  'P2P trading fee' as description,
  -1.0 * fee_amount as amount_currency,
  fee_currency as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'bybit_p2p', p2p_trade_bk, 'fee')) as movement_id
from
  {{ ref('mart_load_bybit_p2p_trades') }}
where
  fee_amount > 0

union all

-- Bybit Deposits
select
  (success_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Bybit' as platform_name,
  'Deposit' as category,
  'Deposit ' || cast(amount as varchar) || ' ' || coin || ' via ' || chain as description,
  amount as amount_currency,
  coin as currency,
  price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'bybit_deposit', deposit_bk, 'main')) as movement_id
from
  {{ ref('mart_load_bybit_deposits') }}

union all

-- Bybit Deposits - Fee
select
  (success_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Bybit' as platform_name,
  'Fee' as category,
  'Deposit fee for ' || coin || ' via ' || chain as description,
  -1.0 * deposit_fee as amount_currency,
  coin as currency,
  price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'bybit_deposit', deposit_bk, 'fee')) as movement_id
from
  {{ ref('mart_load_bybit_deposits') }}
where
  deposit_fee > 0

union all

-- Bybit Withdrawals
select
  (executed_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Bybit' as platform_name,
  'Withdrawal' as category,
  'Withdraw ' || cast(amount as varchar) || ' ' || coin || ' via ' || chain as description,
  -1.0 * amount as amount_currency,  -- Negative for withdrawal
  coin as currency,
  price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'bybit_withdrawal', withdrawal_bk, 'main')) as movement_id
from
  {{ ref('mart_load_bybit_withdrawals') }}

union all

-- Bybit Withdrawals - Fee
select
  (executed_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Bybit' as platform_name,
  'Fee' as category,
  'Withdrawal fee for ' || coin || ' via ' || chain as description,
  -1.0 * withdraw_fee as amount_currency,
  coin as currency,
  price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'bybit_withdrawal', withdrawal_bk, 'fee')) as movement_id
from
  {{ ref('mart_load_bybit_withdrawals') }}
where
  withdraw_fee > 0

union all

-- Telegram General Transactions
select
  transacted_at_utc + interval '3 hours' as transacted_at,
  'Telegram' as platform_name,
  transaction_type as category,
  coalesce(counterparty, 'Telegram transaction') || ' | In: ' || coalesce(cast(amount_in as varchar) || ' ' || currency_in, 'N/A') || ' | Out: ' || coalesce(cast(amount_out as varchar) || ' ' || currency_out, 'N/A') as description,
  case
    when transaction_type = 'Withdraw' and amount_out is not null then
      -1.0 * (amount_out - coalesce(fee_amt, 0))
    else
      coalesce(amount_in, -1.0 * amount_out)
  end as amount_currency,
  coalesce(currency_in, currency_out) as currency,
  case when currency_in is not null then currency_in_price_usd
       else currency_out_price_usd end::double as reference_price_usd,
  md5(concat_ws('|', 'telegram_general', transaction_bk, 'main')) as movement_id
from
  {{ ref('mart_load_telegram_general_transactions') }}
where
  transaction_type not in ('Exchange', 'Transfer to Earn', 'Transfer from Earn')

union all

-- Telegram General Transactions - Fee
select
  transacted_at_utc + interval '3 hours' as transacted_at,
  'Telegram' as platform_name,
  'Fee' as category,
  'Transaction fee' as description,
  -1.0 * fee_amt as amount_currency,
  fee_currency as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'telegram_general', transaction_bk, 'fee')) as movement_id
from
  {{ ref('mart_load_telegram_general_transactions') }}
where
  fee_amt > 0

union all

-- Telegram Exchanges - Out side (what you gave up)
select
  transacted_at_utc + interval '3 hours' as transacted_at,
  'Telegram' as platform_name,
  'Exchange' as category,
  'Exchange ' || cast(amount_out as varchar) || ' ' || currency_out ||
    ' to ' || cast(amount_in as varchar) || ' ' || currency_in as description,
  -1.0 * amount_out as amount_currency,
  currency_out as currency,
  currency_out_price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'telegram_general', transaction_bk, 'exchange_out')) as movement_id
from
  {{ ref('mart_load_telegram_general_transactions') }}
where
  transaction_type = 'Exchange'

union all

-- Telegram Exchanges - In side (what you received)
select
  transacted_at_utc + interval '3 hours' as transacted_at,
  'Telegram' as platform_name,
  'Exchange' as category,
  'Exchange ' || cast(amount_out as varchar) || ' ' || currency_out ||
    ' to ' || cast(amount_in as varchar) || ' ' || currency_in as description,
  amount_in as amount_currency,
  currency_in as currency,
  currency_in_price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'telegram_general', transaction_bk, 'exchange_in')) as movement_id
from
  {{ ref('mart_load_telegram_general_transactions') }}
where
  transaction_type = 'Exchange'

union all

-- Telegram Transfer to Earn - Wallet side (outflow)
select
  transacted_at_utc + interval '3 hours' as transacted_at,
  'Telegram' as platform_name,
  'Transfer Out' as category,
  'Transfer to Earn - ' || cast(amount_out as varchar) || ' ' || currency_out as description,
  -1.0 * amount_out as amount_currency,
  currency_out as currency,
  currency_out_price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'telegram_general', transaction_bk, 'to_earn_wallet')) as movement_id
from
  {{ ref('mart_load_telegram_general_transactions') }}
where
  transaction_type = 'Transfer to Earn'

union all

-- Telegram Transfer to Earn - Earn side (topup)
select
  transacted_at_utc + interval '3 hours' as transacted_at,
  'Telegram' as platform_name,
  'Earn Topup' as category,
  'Transfer to Earn - ' || cast(amount_out as varchar) || ' ' || currency_out as description,
  amount_out as amount_currency,
  currency_out as currency,
  currency_out_price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'telegram_general', transaction_bk, 'to_earn_earn')) as movement_id
from
  {{ ref('mart_load_telegram_general_transactions') }}
where
  transaction_type = 'Transfer to Earn'

union all

-- Telegram Transfer from Earn - Earn side (withdrawal)
select
  transacted_at_utc + interval '3 hours' as transacted_at,
  'Telegram' as platform_name,
  'Earn Withdrawal' as category,
  'Transfer from Earn - ' || cast(amount_in as varchar) || ' ' || currency_in as description,
  -1.0 * amount_in as amount_currency,
  currency_in as currency,
  currency_in_price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'telegram_general', transaction_bk, 'from_earn_earn')) as movement_id
from
  {{ ref('mart_load_telegram_general_transactions') }}
where
  transaction_type = 'Transfer from Earn'

union all

-- Telegram Transfer from Earn - Wallet side (inflow)
select
  transacted_at_utc + interval '3 hours' as transacted_at,
  'Telegram' as platform_name,
  'Transfer In' as category,
  'Transfer from Earn - ' || cast(amount_in as varchar) || ' ' || currency_in as description,
  amount_in as amount_currency,
  currency_in as currency,
  currency_in_price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'telegram_general', transaction_bk, 'from_earn_wallet')) as movement_id
from
  {{ ref('mart_load_telegram_general_transactions') }}
where
  transaction_type = 'Transfer from Earn'

union all

-- Telegram P2P trades exchange two currencies. Fees stay separate below.
select
  completed_at_utc + interval '3 hours' as transacted_at,
  'Telegram' as platform_name,
  'P2P Trade' as category,
  ad_type || ' as ' || role || ' - ' || cast(net_crypto_amt as varchar) || ' ' ||
    crypto_currency || ' for ' || cast(fiat_amt as varchar) || ' ' || fiat_currency ||
    ' - ' || leg.side as description,
  leg.amount as amount_currency,
  leg.currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'telegram_p2p', p2p_trade_bk, leg.side)) as movement_id
from
  {{ ref('mart_load_telegram_p2p_trades') }}
cross join lateral (
  values
    ('Crypto', crypto_currency, case upper(role)
      when 'BUYER' then net_crypto_amt when 'SELLER' then -net_crypto_amt end),
    ('Fiat', fiat_currency, case upper(role)
      when 'BUYER' then -fiat_amt when 'SELLER' then fiat_amt end)
) as leg(side, currency, amount)

union all

-- Telegram P2P Trades - Fee
select
  completed_at_utc + interval '3 hours' as transacted_at,
  'Telegram' as platform_name,
  'Fee' as category,
  'P2P trading fee' as description,
  -1.0 * paid_fee_crypto_amt as amount_currency,
  crypto_currency as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'telegram_p2p', p2p_trade_bk, 'fee')) as movement_id
from
  {{ ref('mart_load_telegram_p2p_trades') }}
where
  paid_fee_crypto_amt > 0

union all

-- Binance Fiat Orders
select
  (executed_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Binance' as platform_name,
  'Fiat ' || transaction_type as category,
  transaction_type || ' ' || cast(indicated_amt as varchar) || ' via ' || method as description,
  case when transaction_type = 'Deposit' then amount else -1.0 * amount end as amount_currency,
  fiat_currency as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'binance_fiat_order', fiat_order_bk, 'main')) as movement_id
from
  {{ ref('mart_load_binance_fiat_orders') }}

union all

-- Binance Fiat Orders - Fee
select
  (executed_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Binance' as platform_name,
  'Fee' as category,
  'Fiat ' || transaction_type || ' fee via ' || method as description,
  -1.0 * total_fee as amount_currency,
  fiat_currency as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'binance_fiat_order', fiat_order_bk, 'fee')) as movement_id
from
  {{ ref('mart_load_binance_fiat_orders') }}
where
  total_fee > 0

union all

-- Bybit Convert Trades - From (what you gave up)
select
  (created_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Bybit' as platform_name,
  'Convert' as category,
  'Convert ' || cast(from_amt as varchar) || ' ' || from_coin || ' to ' || cast(to_amt as varchar) || ' ' || to_coin || ' - From' as description,
  -1.0 * from_amt as amount_currency,
  from_coin as currency,
  from_price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'bybit_convert', convert_trade_bk, 'from')) as movement_id
from
  {{ ref('mart_load_bybit_convert_trades') }}

union all

-- Bybit Convert Trades - To (what you received)
select
  (created_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Bybit' as platform_name,
  'Convert' as category,
  'Convert ' || cast(from_amt as varchar) || ' ' || from_coin || ' to ' || cast(to_amt as varchar) || ' ' || to_coin || ' - To' as description,
  to_amt as amount_currency,
  to_coin as currency,
  to_price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'bybit_convert', convert_trade_bk, 'to')) as movement_id
from
  {{ ref('mart_load_bybit_convert_trades') }}

union all

-- Binance Fiat Payments - Fiat side
select
  (executed_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Binance' as platform_name,
  'Fiat Payment' as category,
  transaction_type || ' ' || cast(obtain_amt as varchar) || ' ' || crypto_currency || ' for ' || cast(source_amt as varchar) || ' ' || fiat_currency || ' via ' || payment_method || ' - Fiat' as description,
  case
    when upper(transaction_type) = 'BUY' then -1.0 * source_amt  -- When buying crypto, you pay fiat
    when upper(transaction_type) = 'SELL' then source_amt  -- When selling crypto, you receive fiat
  end as amount_currency,
  fiat_currency as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'binance_fiat_payment', fiat_payment_bk, 'fiat')) as movement_id
from
  {{ ref('mart_load_binance_fiat_payments') }}

union all

-- Binance Fiat Payments - Crypto side
select
  (executed_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Binance' as platform_name,
  'Fiat Payment' as category,
  transaction_type || ' ' || cast(obtain_amt as varchar) || ' ' || crypto_currency || ' for ' || cast(source_amt as varchar) || ' ' || fiat_currency || ' via ' || payment_method || ' - Crypto' as description,
  case
    when upper(transaction_type) = 'BUY' then obtain_amt  -- When buying crypto, you receive crypto
    when upper(transaction_type) = 'SELL' then -1.0 * obtain_amt  -- When selling crypto, you give up crypto
  end as amount_currency,
  crypto_currency as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'binance_fiat_payment', fiat_payment_bk, 'crypto')) as movement_id
from
  {{ ref('mart_load_binance_fiat_payments') }}

union all

-- Binance Fiat Payments - Fee
select
  (executed_at_utc at time zone 'UTC') + interval '3 hours' as transacted_at,
  'Binance' as platform_name,
  'Fee' as category,
  'Fiat payment fee via ' || payment_method as description,
  -1.0 * total_fee as amount_currency,
  fiat_currency as currency,
  null::double as reference_price_usd,
  md5(concat_ws('|', 'binance_fiat_payment', fiat_payment_bk, 'fee')) as movement_id
from
  {{ ref('mart_load_binance_fiat_payments') }}
where
  total_fee > 0

union all

-- Bybit Earn Yield (Staking/APY yield distributions)
select
  (created_at_utc at time zone 'Europe/Moscow') as transacted_at,
  'Bybit' as platform_name,
  'Yield' as category,
  'Earn yield distribution (' || yieldType || ')' as description,
  amount as amount_currency,
  coin as currency,
  price_usd::double as reference_price_usd,
  md5(concat_ws('|', 'bybit_earn_yield', earn_yield_bk, 'main')) as movement_id
from
  {{ ref('mart_load_bybit_earn_yield') }}
