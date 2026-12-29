{{ config(materialized='view', alias='view_pnl_events') }}

select portfolio, instrument, transacted_at, event_id, seq, event_type, side, quantity,
       balance, estimated, usd_rub, gross_amount_rub, execution_price_rub, income_rub,
       fees_rub, taxes_rub, realized_pnl_rub, cost_change_rub, gross_amount_usd,
       execution_price_usd, income_usd, fees_usd, taxes_usd, realized_pnl_usd,
       cost_change_usd, current_usd_rub, current_fx_rub, share_cost_rub, fund_units,
       fund_cash_rub, cash_difference_rub, included_yield_usd, bybit_accounts, bybit_quantity,
       open_earn_units
from {{ ref('mart_pnl_events') }}
