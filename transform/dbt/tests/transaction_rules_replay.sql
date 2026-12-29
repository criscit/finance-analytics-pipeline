-- Replay reviewed operations as new arrivals without any manual exceptions.
with samples as (
  select platform_name, {{ transaction_description_key('source_description') }} as description_key,
         expense_type, category, subcategory, source_description, description
  from {{ ref('transaction_overrides') }}
), expected as (
  select platform_name, description_key,
         {% for field in ['expense_type', 'category', 'subcategory'] %}
         case when count(distinct ({{ field }} is null, {{ field }})) = 1
              then max({{ field }}) end as {{ field }},
         {% endfor %}
         case when count(distinct description) = 1 and countif(description = source_description) = 0
              then max(description) end as display_description
  from samples where description_key is not null group by platform_name, description_key
)
select platform_name, description_key from expected e
left join {{ ref('transaction_rules') }} r using (platform_name, description_key)
where r.priority is distinct from 30
   or (e.category, e.subcategory, e.expense_type, e.display_description)
      is distinct from (r.category, r.subcategory, r.expense_type, r.display_description)
