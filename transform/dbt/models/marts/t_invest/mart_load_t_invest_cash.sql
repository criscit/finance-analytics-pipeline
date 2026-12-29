with expanded as (
  {% for kind in ['money', 'blocked'] %}
  select snapshot_at, account_id, is_current, '{{ kind }}' as balance_type,
         unnest(balances.{{ kind }}::json[]) as cash
  from {{ ref('core_load_t_invest') }}
  {% if not loop.last %}union all{% endif %}
  {% endfor %}
)
select
  snapshot_at, account_id, is_current, balance_type,
  upper(cash->>'currency') as currency,
  {{ t_invest_amount('cash') }} as amount
from expanded
