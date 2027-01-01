# T-Invest

Set T_INVEST_TOKEN in the ignored .env file to a read-only production token.
Run `make build-t-invest` to refresh DuckDB without publishing reports.
The monthly Dagster job runs the same ingestion after marketplace collection.
An unset token skips the monthly API step. An API error fails the job.
The manual build does not contact the broker.

The REST client uses the public Russian Trusted Root CA from
https://gu-st.ru/content/lending/russian_trusted_root_ca_pem.crt only for this API.
Keep TLS verification enabled when rotating the public certificate.

Each successful refresh replaces the current UTC day's snapshot in prod_raw.t_invest.
The latest history per account contains executed operations from account opening.
Earlier portfolio snapshots exist only for days when collection ran.

- prod_mart.t_invest_accounts contains account totals in RUB.
- prod_mart.t_invest_positions contains instrument quantities and prices.
- prod_mart.t_invest_cash separates money and blocked balances.
- prod_mart.t_invest_operations uses account and operation IDs as the unique key.

Filter snapshots by is_current for current holdings. Assets shows the managed
TRES account as one Bank Earn balance. Other accounts show securities and cash
individually. Amount Currency holds units, Currency holds the ticker, and Amount RUB
includes accrued bond interest. Comments show the accrued amount for each bond position.
Rebuild imart_bind_assets
after initial ingestion to enable it. The monthly export does this automatically.
Spendings includes each executed operation in Moscow time. Exclude Investment Trade
and Investment Transfer when calculating consumption. Funding also appears on the bank side.
