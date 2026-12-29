-- Compare FIFO with the independent managed account cash flows to the kopeck.
{% set accounts = ref('mart_load_t_invest_accounts') %}
{% set operations = ref('mart_load_t_invest_operations') %}
{% set events = ref('imart_pnl_events') %}
{% if execute and adapter.get_relation(database=accounts.database, schema=accounts.schema, identifier=accounts.identifier) %}
with managed as (
  select distinct account_id from {{ accounts }} where is_tres
), funding as (
  select sum(payment) as contributed
  from {{ operations }} join managed using (account_id)
  where operation_type in ('OPERATION_TYPE_INPUT','OPERATION_TYPE_OUTPUT')
), ledger as (
  select sum(quantity) as units, max(fund_units) as held, max(fund_cash_rub) as cash,
    sum(cost_change_rub) as basis, sum(realized_pnl_rub) + max(cash_difference_rub) as realized
  from {{ events }}
  where portfolio = 'T-Invest' and instrument = 'TRES'
)
select * from ledger cross join funding
where held is not null and (units <> held or
  round(basis + cash - realized, 2) is distinct from round(contributed, 2))
{% else %}
select 1 where false
{% endif %}
