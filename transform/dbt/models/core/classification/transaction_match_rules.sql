{{ config(alias='core_transaction_match_rules') }}
{% set db = env_var('DUCKDB_PATH', '/app/data/warehouse/analytics.duckdb') | replace('\\', '/') %}
{% set path = ((db.rpartition('/')[0] or '.') ~ '/transaction_match_rules.csv') | replace("'", "''") %}

{% if execute and run_query("select count(*) from glob('" ~ path ~ "')").rows[0][0] %}
select trim(rule_id) as rule_id, trim(platform_name) as platform_name, match_type,
       case when match_type = 'exact' then {{ match_description('pattern') }}
            else pattern end as pattern,
       direction, priority::integer as priority, is_active::boolean as is_active,
       valid_from::date as valid_from, expense_type, category, subcategory,
       display_description, comment
from read_csv('{{ path }}', header=true, all_varchar=true, delim=',')
{% else %}
select null::varchar as rule_id, null::varchar as platform_name, null::varchar as match_type,
       null::varchar as pattern, null::varchar as direction, null::integer as priority,
       null::boolean as is_active, null::date as valid_from, null::varchar as expense_type,
       null::varchar as category, null::varchar as subcategory,
       null::varchar as display_description, null::varchar as comment
where false
{% endif %}
