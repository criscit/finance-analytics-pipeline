-- Validate labels independently of the current export during migration.
with labels as (
  {{ resolve_transaction_matches(ref('transaction_rule_matches')) }}
), classified as (
  {{ classify_movements(ref('imart_bind_transaction_legs'), ref('transaction_overrides'),
                        ref('transaction_rules'), ref('dim_transaction_category'),
                        ref('seed_map_transaction_category'), ref('transaction_rule_matches')) }}
)
select movement_id from classified group by movement_id having count(*) <> 1
union all
select o.movement_id from {{ ref('transaction_overrides') }} o
left join classified c using (movement_id)
left join labels l using (movement_id)
where c.movement_id is null or c.needs_review or not c.is_override
   or (c.category, c.subcategory, c.expense_type, c.description, c.comment)
      is distinct from (o.category, o.subcategory, o.expense_type,
         case when o.description is not distinct from o.source_description
              then coalesce(l.display_description, o.description) else o.description end, o.comment)
