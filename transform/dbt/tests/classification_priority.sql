with inputs(movement_id, platform_name, category, description) as (
  values ('manual', 'Bank', 'A', 'X'), ('tie', 'Bank', 'A', 'X'),
         ('exact', 'Bank', 'B', 'X'), ('fallback', 'Bank', 'A', 'Y')
), overrides(movement_id, category, subcategory, expense_type, description, comment) as (
  values ('manual', 'Food', null::varchar, null::varchar, 'Edited', 'Keep')
), rules(platform_name, source_category, source_description, category, subcategory, priority) as (
  values ('Bank', 'A', 'X', 'Food', null::varchar, 30),
         ('Bank', 'A', 'X', 'Other', null, 30),
         ('Bank', null, 'X', 'Other', null, 20),
         (null, 'A', null, 'Food', null, 10)
), categories(category, subcategory, default_expense_type) as (
  values ('Food', null::varchar, 'Needs')
), actual as (
  {{ classify_movements('inputs', 'overrides', 'rules', 'categories') }}
), expected(movement_id, category, expense_type, needs_review, description, comment) as (
  values ('manual', 'Food', null, false, 'Edited', 'Keep'),
         ('tie', 'Uncategorized', null, true, 'X', null),
         ('exact', 'Other', null, false, 'X', null),
         ('fallback', 'Food', 'Needs', false, 'Y', null)
)
select * from expected
except all
select movement_id, category, expense_type, needs_review, description, comment from actual
