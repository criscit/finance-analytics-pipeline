{% macro marketplace_core() %}
, keyed as (
  select
    * exclude (source_key, processed_at),
    transacted_at - interval '3 hours' as transacted_at_utc,
    md5(platform_name || '|' || key_source || '|' || source_key) as operation_bk
  from classified
)
select
  *,
  md5(operation_bk || '|' || coalesce(order_item_num::varchar, 'operation')) as transaction_bk,
  case
    when operation_status = 'failed' then 'failed'
    when order_item_num is null then 'operation_only'
    when count(item_amt_rub) over op = count(*) over op
      and sum(item_amt_rub) over op = -order_amt_rub then 'item_totals'
    else 'first_line'
  end as allocation_method,
  current_timestamp at time zone 'UTC' as processed_at
from keyed
window op as (partition by operation_bk)
{% endmacro %}

{% macro marketplace_mart(relation, platform) %}
select
  transaction_bk, operation_bk, platform_name, operation_kind, allocation_method,
  transacted_at_utc, coalesce(item_nm, operation_type_nm, operation_kind) as description,
  order_item_num, item_nm, item_amt_rub,
  {% if platform == 'wb' %}
  item_qty, item_price_rub, null::varchar as item_status_nm,
  {% else %}
  null::decimal(18,3) as item_qty, null::decimal(18,2) as item_price_rub, item_status_nm,
  {% endif %}
  cash_flow_rub as transaction_amt,
  'RUB' as transaction_currency_cd,
  case when operation_kind = 'top_up' then 0::decimal(18,2) else -cash_flow_rub end as spending_rub,
  current_timestamp at time zone 'UTC' as processed_at
from {{ relation }}
where operation_status = 'settled'
{% endmacro %}

{% macro marketplace_reconciliation(relation) %}
select operation_bk
from {{ relation }}
group by operation_bk
having operation_bk is null
  or count(distinct order_amt_rub) <> 1
  or count(distinct transacted_at_utc) <> 1
  or count(distinct operation_kind) <> 1
  or count(distinct operation_status) <> 1
  or bool_or(operation_status = 'unknown' or operation_kind = 'unknown')
  or bool_or(operation_status = 'failed' and cash_flow_rub <> 0)
  or bool_or(operation_status = 'settled' and
       ((operation_kind in ('refund', 'top_up') and order_amt_rub <= 0)
       or (operation_kind in ('purchase', 'subscription') and order_amt_rub >= 0)))
  or bool_or(allocation_method = 'item_totals' and cash_flow_rub <> -item_amt_rub)
  or bool_or(allocation_method = 'first_line' and order_item_num <> 1 and cash_flow_rub <> 0)
  or (count(*) > 1 and (count(order_item_num) <> count(*) or min(order_item_num) <> 1
      or max(order_item_num) <> count(*) or bool_or(operation_kind in ('refund', 'top_up'))))
  or sum(cash_flow_rub) <> max(case when operation_status = 'failed' then 0 else order_amt_rub end)
{% endmacro %}
