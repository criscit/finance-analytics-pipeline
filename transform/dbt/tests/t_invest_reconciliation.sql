with expected as (
  select account_id, len(operations) as operation_count
  from {{ ref('core_load_t_invest') }}
  where latest_for_account
), actual as (
  select account_id, count(*) as operation_count
  from {{ ref('mart_load_t_invest_operations') }}
  group by account_id
)
select account_id from expected full join actual using (account_id)
where expected.operation_count is distinct from coalesce(actual.operation_count, 0)
union all
select account_id from {{ ref('mart_load_t_invest_accounts') }}
where account_status = 'ACCOUNT_STATUS_OPEN' and total_rub is null
