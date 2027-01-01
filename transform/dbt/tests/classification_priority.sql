with inputs(movement_id, platform_name, category, description) as (
  values ('wb', 'Bank', 'A', 'WILDBERRIES'), ('item', 'WB', 'A', 'Power adapter'),
         ('manual', 'Bank', 'A', 'X'), ('tie', 'Bank', 'A', 'X'),
         ('reviewed_sugar', 'Bank', 'C', 'Candy'),
         ('legacy', 'Bank', 'B', 'Y'), ('fallback', 'Bank', 'A', '123!'),
         ('repeat', 'Bank', 'C', '  КАФЕ 42   Уют! '), ('other', 'Wallet', 'C', 'кафе уют'),
         ('sub', 'Bank', 'B', 'Ozon 7'), ('type', 'Bank', 'C', 'Sweet'),
         ('none', 'Bank', 'C', 'Food'), ('mixed', 'Bank', 'C', 'Store 3'), ('sugar', 'Bank', 'C', 'Candy')
), overrides(movement_id, category, subcategory, expense_type, description, comment) as (
  values ('manual', 'Food', null::varchar, null::varchar, 'Edited', 'Keep')
       , ('reviewed_sugar', 'Grocery', 'Sugar', null, 'Candy', null)
), samples(platform_name, source_description, expense_type, category, subcategory, description, priority) as (
  values ('Bank', 'Wildberries', 'Needs', 'Marketplace', 'Electronics', 'Adapter', 30),
         ('WB', 'Power adapter', 'Needs', 'Marketplace', 'Electronics', 'Adapter', 30),
         ('Bank', 'X', 'Needs', 'Food', 'Snack', 'New', 30),
         ('Bank', 'X', 'Needs', 'Other', 'Snack', 'New', 30),
         ('Bank', 'X', null, 'Legacy', null, 'Old', 20),
         ('Bank', 'Y', null, 'Other', null, 'Translated', 20),
         ('Bank', 'Кафе Уют', 'Wants', 'Coffee', null, 'Cozy Cafe', 30),
         ('Wallet', 'Кафе Уют', 'Needs', 'Grocery', null, 'Cozy Market', 30),
         ('Bank', 'Ozon 1', 'Needs', 'Marketplace', 'Home', 'Ozon 1', 30),
         ('Bank', 'Ozon 2', 'Needs', 'Marketplace', 'Clothing', 'Ozon 2', 30),
         ('Bank', 'Sweet', 'Needs', 'Food', 'Snack', 'Sweet', 30),
         ('Bank', 'Sweet', 'Wants', 'Food', 'Snack', 'Sweet', 30),
         ('Bank', 'Food', 'Needs', 'Food', null, 'Food', 30),
         ('Bank', 'Food', 'Needs', 'Food', 'Snack', 'Food', 30),
         ('Bank', 'Store 1', 'Needs', 'Food', null, 'Coffee', 30),
         ('Bank', 'Store 2', 'Needs', 'Food', null, 'Tea', 30),
         ('Bank', 'Candy', 'Needs', 'Restaurants', 'Sugar', 'Candy', 30),
         ('Bank', '123!', 'Wants', 'Other', null, 'Never match', 30)
), rules as (
  {{ transaction_label_rules('samples') }}
), defaults(category_raw, category_new) as (
  values ('A', 'Food')
), categories(category, subcategory, default_expense_type) as (
  values ('Food', null::varchar, 'Needs'), ('Food', 'Snack', 'Wants')
), actual as (
  {{ classify_movements('inputs', 'overrides', 'rules', 'categories', 'defaults') }}
), expected(movement_id, category, subcategory, expense_type, needs_review, description, comment) as (
  values ('wb', 'Marketplace', null, 'Needs', false, 'WILDBERRIES', null),
         ('item', 'Marketplace', 'Electronics', 'Needs', false, 'Adapter', null),
         ('manual', 'Food', null, null, false, 'Edited', 'Keep'),
         ('reviewed_sugar', 'Grocery', 'Sugar', null, false, 'Candy', null),
         ('tie', 'NONE', 'Snack', 'Needs', true, 'New', null),
         ('legacy', 'Other', null, null, false, 'Translated', null),
         ('fallback', 'Food', null, 'Needs', false, '123!', null),
         ('repeat', 'Coffee', null, 'Wants', false, 'Cozy Cafe', null),
         ('other', 'Grocery', null, 'Needs', false, 'Cozy Market', null),
         ('sub', 'Marketplace', null, 'Needs', false, 'Ozon 7', null),
         ('type', 'Food', 'Snack', null, true, 'Sweet', null),
         ('none', 'Food', null, 'Needs', true, 'Food', null),
         ('mixed', 'Food', null, 'Needs', true, 'Store 3', null),
         ('sugar', 'Restaurants', 'Sugar', 'Wants', false, 'Candy', null)
), labels as (
  select movement_id, category, subcategory, expense_type, needs_review, description, comment from actual
)
(select * from expected except all select * from labels)
union all
(select * from labels except all select * from expected)
