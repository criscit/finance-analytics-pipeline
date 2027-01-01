{{ config(materialized='table') }}

{% set path = env_var('DUCKDB_PATH', '/app/data/warehouse/analytics.duckdb') | replace('\\', '/') %}
{% set archive = (path.rpartition('/')[0] or '.') ~ '/t_bank_recovery.csv' %}
{% set archive = archive | replace("'", "''") %}

with recovery as (
  {% if execute and run_query("select count(*) from glob('" ~ archive ~ "')").rows[0][0] %}
  select transacted_at::timestamp as transacted_at, category_nm, description,
         transaction_amt::double as transaction_amt, transaction_currency_cd
  from read_csv('{{ archive }}', header=true, all_varchar=true)
  {% else %}
  select null::timestamp as transacted_at, null::varchar as category_nm,
         null::varchar as description, null::double as transaction_amt,
         null::varchar as transaction_currency_cd
  where false
  {% endif %}
), combined as (
  -- Archived reports use Moscow wall time and omit card and reward details.
  select coalesce(s.transacted_at, r.transacted_at) as transacted_at,
         s.card_last4, case when r.transacted_at is not null then 'OK' else s.status_nm end as status_nm,
         coalesce(s.category_nm, r.category_nm) as category_nm,
         coalesce(s.description, r.description) as description,
         coalesce(s.transaction_amt, r.transaction_amt) as transaction_amt,
         coalesce(s.transaction_currency_cd, r.transaction_currency_cd) as transaction_currency_cd,
         s.total_rewards_amt, r.transacted_at is not null as archived
  from {{ ref('stg_load_t_bank_transactions') }} s
  full outer join recovery r
    on s.status_nm = 'OK' and s.transacted_at = r.transacted_at
   and s.transaction_amt = r.transaction_amt
   and s.transaction_currency_cd = r.transaction_currency_cd
   and s.description = r.description
)

select
  md5(
    concat_ws(
      '|',
      't_bank',
      transacted_at,
      transaction_amt,
      coalesce(case when not archived then card_last4 end, 'no_card_last4')
    )
  ) as transaction_bk,
  card_last4,
  case when status_nm = 'Ошибка' then 'FAILED' else status_nm end as status_nm,
  category_nm,
  description,
  transaction_amt,
  transaction_currency_cd,
  transacted_at - interval '3 hours' as transacted_at_utc,
  total_rewards_amt,
  current_timestamp at time zone 'UTC' AS processed_at
from combined
