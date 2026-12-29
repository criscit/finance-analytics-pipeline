-- Incomplete history cannot yield realized profit. Open FIFO cost cannot be negative.
with ledger as (
  select *,
    sum(cost_change_rub) over history as open_rub,
    sum(cost_change_usd) over history as open_usd,
    bool_or(gross_amount_rub is null or quantity is null or balance < -1e-10)
      over history as incomplete,
    bool_or(usd_rub is null) over history as missing_fx
  from {{ ref('imart_pnl_events') }}
  window history as (partition by portfolio, instrument order by seq)
)
select portfolio, instrument, seq from ledger
where (incomplete and (realized_pnl_rub is not null or realized_pnl_usd is not null))
   or (missing_fx and realized_pnl_usd is not null)
   or (not incomplete and (realized_pnl_rub is null or not isfinite(realized_pnl_rub)
       or open_rub < -0.00001
       or (not missing_fx and (realized_pnl_usd is null or not isfinite(realized_pnl_usd)
           or open_usd < -0.00001))))
   or (portfolio = 'Crypto' and instrument = 'TON')
   or (event_type in ('Yield','Gift from','Bonus') and (quantity <= 0 or income_rub is distinct from gross_amount_rub))
