{{ config(alias='core_transaction_rules') }}
{% set legacy = source('classification', 'map_transaction_description') %}

with samples as (
  select platform_name, source_description, expense_type, category, subcategory, description,
         30 as priority
  from {{ ref('transaction_overrides') }}
  {% if execute and adapter.get_relation(database=legacy.database, schema=legacy.schema, identifier=legacy.identifier) %}
  union all
  select platform_name, description_raw, null, category_new, nullif(subcategory_new, 'Restaurants'), description_new, 20
  from {{ legacy }}
  where nullif(trim(category_new), '') is not null
  {% endif %}
)
select * from ({{ transaction_label_rules('samples') }}) as rules
