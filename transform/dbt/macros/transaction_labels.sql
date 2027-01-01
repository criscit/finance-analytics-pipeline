{% macro transaction_description_key(value) -%}
nullif(trim(regexp_replace(
  regexp_replace(lower(replace({{ value }}, chr(160), ' ')), '[^\p{L}\s]', '', 'g'),
  '\s+', ' ', 'g'
)), '')
{%- endmacro %}

{% macro transaction_label_rules(samples) %}
with keyed as (
  select platform_name, {{ transaction_description_key('source_description') }} as description_key,
         category, subcategory, expense_type, source_description, description, priority
  from {{ samples }}
), preferred as (
  -- A marketplace name on a bank statement does not identify a product.
  select * replace (
    case when merchant_only then null else subcategory end as subcategory,
    case when merchant_only then source_description else description end as description
  )
  from (
    select *, description_key in (
      'wildberries', 'wb', 'вайлдберриз', 'вб', 'ozon', 'ozonru', 'озон',
      'aliexpress', 'avito', 'авито', 'яндекс маркет', 'яндексмаркет', 'yandex market'
    ) as merchant_only
    from keyed
  )
  where description_key is not null
  qualify priority = max(priority) over (partition by platform_name, description_key)
)
select platform_name, description_key,
       {% for field in ['expense_type', 'category', 'subcategory'] %}
       case when count({{ field }}) = count(*) and count(distinct {{ field }}) = 1
            then min({{ field }}) end as {{ field }},
       {% endfor %}
       case when count(description) = count(*) and count(distinct description) = 1
                 and bool_and(description <> source_description)
            then min(description) end as display_description,
       count(distinct (expense_type, category, subcategory)) > 1
          or (bool_or(description <> source_description) and count(distinct description) > 1)
          as needs_review,
       max(priority) as priority
from preferred
group by platform_name, description_key
{% endmacro %}
