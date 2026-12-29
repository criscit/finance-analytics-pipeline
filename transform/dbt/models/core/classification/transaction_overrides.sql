{{ config(alias='core_transaction_overrides') }}

{% set path = env_var('DUCKDB_PATH', '/app/data/warehouse/analytics.duckdb') | replace('\\', '/') %}
{% set labels = ((path.rpartition('/')[0] or '.') ~ '/transaction_overrides.csv') | replace("'", "''") %}

{% if execute and run_query("select count(*) from glob('" ~ labels ~ "')").rows[0][0] %}
select movement_id, platform_name, source_category, source_description,
       case when subcategory = 'Sugar' then 'Wants' else expense_type end as expense_type,
       category, nullif(subcategory, 'Restaurants') as subcategory, description, comment
from read_csv('{{ labels }}', header=true, all_varchar=true)
{% else %}
select null::varchar as movement_id, null::varchar as platform_name,
       null::varchar as source_category, null::varchar as source_description,
       null::varchar as expense_type, null::varchar as category, null::varchar as subcategory,
       null::varchar as description, null::varchar as comment
where false
{% endif %}
