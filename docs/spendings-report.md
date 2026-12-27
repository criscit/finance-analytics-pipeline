# Spendings report

Set `FINANCE_REPORT_START_DATE=2026-01-01` in the project `.env`. The start
date is inclusive in report time. Both CSV and Sheets use this setting for
incoming transactions. The warehouse keeps all years. Assets snapshots are independent.
Recreate the Compose worker after changing the environment.

Changing the date does not move existing Sheets rows. Archive and verify rows
before shortening the live period. Moving the start date back requires a
backfill in Sheets because its exporter appends only newer timestamps per platform.

## CSV destinations and rollover

The DuckDB CSV assets replace `Results/transactions.csv` and `Results/assets.csv`
under `FINANCE_DIR_HOST` on Google Drive. They export the integration views with
their original column names and include backfills. Only transactions use the
report start date. Source collectors read their last timestamp from the Drive
transaction file. Keep manual entries and corrections in Google Sheets.

Before replacing the transaction file, the exporter archives older years under
`Results/Archive/YYYY transactions.csv`. It refuses to overwrite a different
annual file. Technical snapshots and manifests go to
`Archive/Bank/Exports/YYYYMMDD/`. Maintenance rotates the ten most recent dated
folders and leaves annual files alone.

Sheets keeps its own update rules. Spendings appends newer timestamps per platform.
Assets refreshes rows tagged `finance-analytics-pipeline` when the incoming snapshot
is nonempty. Both `export_pipeline` and `monthly_full_pipeline` run `export_obsidian`
after both Sheets writers succeed. Monthly maintenance waits for the vault and
both Drive exports.

Run `make export-obsidian` after editing Sheets to refresh the vault independently.
It reads both tabs together with read-only access. The destination is
`FINANCE_OBSIDIAN_DIR_HOST`, normally `goals/Finance Reports/src/`. Assets becomes
`assets.csv` and Spendings becomes `transactions.csv`. These copies preserve the
sheet headers, row order, calculated values, manual entries and comments. Dates
use ISO timestamps. The vault export applies no cutoff or archive rotation.

## Data flow

1. Source models retain original currencies, trade legs, fees and execution prices.
   The technical view `prod_integration_mart.view_transaction_legs` expresses each
   signed movement in one native currency, including enriched T Bank receipt lines.
2. Dagster refreshes `prod_core.dim_exchange_rate` for missing date and currency
   keys. Each rate prices one unit. USD and KGS use the latest effective
   [Bank of Russia quote](https://www.cbr.ru/development/SXML/) on or before
   the report date, accounting for the published nominal. The maximum carry is
   14 days. RUB and USD retain their original amounts.
3. USDT, USDC, USDe and FDUSD use a one USD valuation assumption. Other tokens
   use a unique positive daily wallet reference price or an exact UTC daily
   USDT candle from Binance, KuCoin or OKX. Missing quotes fail the refresh
   before export. The cache retains each price source. Execution prices are
   unsuitable for this daily valuation.
4. `prod_integration_mart.view_transactions` applies the description mapping
   and exposes DateTime, Platform Name, Category, SubCategory, Description,
   Amount RUB, Amount USD and Comment. Amounts retain full precision. Sheets
   displays two decimals. Manual rows and comments live in Sheets. A new
   export appends blank comments and leaves existing rows untouched.
   Before replacing the sheet, preserve its manual rows and annotations separately.

## Rebuild outside Dagster

Run from the repository root with the desired DuckDB file selected. The
first refresh requires network access. Rebuilding with all prices cached
does not request new quotes.

```bash
export DUCKDB_PATH="$PWD/data/warehouse/analytics.duckdb"
poetry run dbt run --project-dir transform/dbt --profiles-dir transform/dbt/profiles --select imart_bind_transaction_legs
poetry run python -m src.exchange_rates
poetry run dbt build --project-dir transform/dbt --profiles-dir transform/dbt/profiles --select imart_bind_transaction_legs imart_bind_transactions
```

## Backlog

- [Measure execution costs](exchange-execution.md)
- [Classify cash flows](cash-flow-classification.md)
