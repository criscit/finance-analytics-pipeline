{{ config(materialized='view', alias='view_pnl_movements') }}

select portfolio, instrument, transacted_at, event_id, kind, units, gross_rub, income_rub,
       fees_rub, taxes_rub, estimated
from {{ ref('mart_pnl_movements') }}
