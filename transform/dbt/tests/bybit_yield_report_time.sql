-- Compare against the original Unix milliseconds, independently of the session timezone.
with expected as (
  select epoch_ms(createdAt_ms) + interval '3 hours' as transacted_at, coin as currency, amount
  from {{ ref('stg_load_bybit_earn_yield') }}
  where status = 'Success'
), actual as (
  select transacted_at, currency, amount_currency as amount
  from {{ ref('imart_bind_transaction_legs') }}
  where platform_name = 'Bybit'
    and category = 'Yield'
)
(select * from expected except all select * from actual)
union all
(select * from actual except all select * from expected)
