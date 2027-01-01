select rule_id from {{ ref('transaction_match_rules') }}
where nullif(rule_id, '') is null or nullif(platform_name, '') is null
   or nullif(trim(pattern), '') is null or valid_from is null or is_active is null
   or direction is null or direction not in ('any', 'debit', 'credit')
   or match_type is null or match_type not in ('exact', 'regex')
   or priority is null or (match_type = 'exact' and priority not between 80 and 99)
   or (match_type = 'regex' and priority not between 60 and 79)
   or (match_type = 'regex' and regexp_matches('', pattern))
   or expense_type is null or expense_type not in ('Needs','Wants','Habits','Growth','Wealth','Internal')
   or nullif(trim(category), '') is null
union all
select rule_id from {{ ref('transaction_match_rules') }} group by rule_id having count(*) > 1
