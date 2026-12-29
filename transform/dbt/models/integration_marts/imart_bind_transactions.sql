{{ config(
    materialized='view',
    pre_hook=[
      "create schema if not exists prod_meta",
      "create table if not exists prod_meta.map_transaction_description (
        platform_name varchar, description_raw varchar, category_new varchar,
        subcategory_new varchar, description_new varchar,
        primary key (platform_name, description_raw))"
    ]
) }}

with categorized as (
  select
    t.* exclude (category),
    coalesce(c.category_new, nullif(trim(t.category), ''), 'Uncategorized') as category
  from {{ ref('imart_bind_transaction_legs') }} t
  left join {{ ref('seed_map_transaction_category') }} c
    on c.category_raw = trim(replace(t.category, chr(160), ' '))
)

select
  t.transacted_at, t.platform_name,
  coalesce(nullif(trim(m.category_new), ''), t.category) as category,
  m.subcategory_new as subcategory,
  coalesce(m.description_new, t.description) as description,
  case when t.currency = 'RUB' then t.amount_currency
       else t.amount_currency * fx.rate_rub end::double as amount_rub,
  case when t.currency = 'USD' then t.amount_currency
       else t.amount_currency * fx.rate_usd end::double as amount_usd,
  null::varchar as comment,
  t.movement_id
from categorized t
left join {{ source('valuation', 'dim_exchange_rate') }} fx
  on fx.rate_dt = t.transacted_at::date and fx.currency_cd = t.currency
left join prod_meta.map_transaction_description m
  on m.platform_name = t.platform_name and m.description_raw = t.description
