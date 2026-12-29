{{ config(alias='core_transaction_rules') }}
{% set legacy = source('classification', 'map_transaction_description') %}

-- Reuse an exact source pattern only after repeated observations.
select distinct platform_name, source_category, source_description,
       category, subcategory, 30 as priority
from {{ ref('transaction_overrides') }}
qualify count(*) over (partition by platform_name, source_category, source_description) >= 2
{% if execute and adapter.get_relation(database=legacy.database, schema=legacy.schema, identifier=legacy.identifier) %}
union all
select platform_name, null, description_raw, category_new, subcategory_new, 20
from {{ legacy }}
where nullif(trim(category_new), '') is not null
{% endif %}
union all
select null, category_raw, null, category_new, null, 10
from {{ ref('seed_map_transaction_category') }}
