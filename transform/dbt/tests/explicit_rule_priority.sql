{{ config(tags=['reporting']) }}
with payments(movement_id, platform_name, description, amount_currency, transacted_at) as (
  values ('old','Bank','Spotify P123',-1,date '2026-12-31'),
         ('new','Bank',' SPOTIFY  P123 ',-1,date '2027-01-01'),
         ('manual','Bank','Spotify P123',-1,date '2027-01-01'),
         ('credit','Bank','Spotify P123',1,date '2027-01-01'),
         ('other','Other','Spotify P123',-1,date '2027-01-01'),
         ('exact','Bank','Spotify P456',-1,date '2027-01-01'),
         ('tie','Bank','Spotify P789',-1,date '2027-01-01')
), overrides as (
  select 'manual' as movement_id, 'Edited' as description, 'Spotify P123' as source_description
), rules as (
  select *, 'Bank' as platform_name, 'debit' as direction, date '2027-01-01' as valid_from,
         'Wants' as expense_type, 'Subscription' as subcategory, 'Spotify' as display_description
  from (values
    ('regex','regex','spotify p[0-9]+$',60,true,'Entertainment'),
    ('draft','exact','spotify p123',80,false,'Draft'),
    ('exact','exact','spotify p456',80,true,'Exact'),
    ('tie','regex','spotify p789$',60,true,'Other')
  ) r(rule_id, match_type, pattern, priority, is_active, category)
), hits as (
  {{ transaction_matches('payments', 'overrides', 'rules',
       [('regex','Bank','debit','spotify p[0-9]+$'), ('tie','Bank','debit','spotify p789$')]) }}
), actual as (
  {{ resolve_transaction_matches('hits') }}
), expected(movement_id, expense_type, category, subcategory, display_description, needs_review) as (
  values ('new','Wants','Entertainment','Subscription','Spotify',false),
         ('exact','Wants','Exact','Subscription','Spotify',false),
         ('tie','Wants',null,'Subscription','Spotify',true)
)
(select * from actual except all select * from expected)
union all
(select * from expected except all select * from actual)
