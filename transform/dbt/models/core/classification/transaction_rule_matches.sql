{{ config(alias='core_transaction_rule_matches', tags=['reporting']) }}
{% set rules = ref('transaction_match_rules') %}
{% set patterns = [] %}
{% if execute %}
  {% set patterns = run_query("select rule_id, platform_name, direction, pattern from " ~ rules
      ~ " where match_type = 'regex' order by rule_id").rows %}
{% endif %}

{{ transaction_matches(ref('mart_native_movements'), ref('transaction_overrides'), rules, patterns) }}
