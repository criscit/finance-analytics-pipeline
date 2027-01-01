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
`assets.csv`. Spendings rows are split by the DateTime column into
`current_year_transactions.csv` and `previous_year_transactions.csv` using
the current calendar year in Europe/Moscow. Older years are skipped. When the
sheet omits the previous year, its existing file is preserved. DuckDB supplies
`pnl_events.csv`. For Dataview, the vault
export strips commas from every header, e.g. `Amount, RUB` becomes `Amount RUB`.
The CSV delimiter stays a comma. The exporter preserves commas in cell values,
row order, calculated values, manual entries and comments. Dates
use ISO timestamps.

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
4. `prod_integration_mart.view_transactions` applies the classification rules below
   and exposes DateTime, Platform Name, Category, SubCategory, Description,
   Amount RUB, Amount USD and Comment. Amounts retain full precision. Sheets
   displays two decimals. Manual rows and comments live in Sheets. A new
   export appends blank comments and leaves existing rows untouched.
   Before replacing the sheet, preserve its manual rows and annotations separately.

## Category rules

The private `data/warehouse/transaction_match_rules.csv` lives beside DuckDB.
Run `dbt build` with the `build_reports` selector after editing it. Without this file
the classifier uses the original overrides, learned labels and bank defaults.

Each row has these columns, in order:

```csv
rule_id,platform_name,match_type,pattern,direction,priority,is_active,valid_from,expense_type,category,subcategory,display_description,comment
example,Bank,regex,(^| )example p[a-z0-9]+( purchase)?$,debit,60,false,2027-01-01,Wants,Entertainment,Subscription,Example,Review before enabling
```

Manual labels and edited descriptions always win. A rule can standardize an
unchanged bank description even on a manually categorized movement.
Explicit rules match the platform and
direction (`debit`, `credit` or `any`) from the inclusive local transaction date.
Exact rules use priorities 80–99 and regex rules 60–79. Higher numbers win.
Descriptions are lowercased with whitespace collapsed. Digits and punctuation
remain available to RE2 patterns. Matching rules at equal top priority keep
the fields they agree on and flag conflicts in `needs_review`.
The rule comment is private. The display description is optional.

Review `prod_core.view_classification_candidates` for repeated descriptions
with consistent manual labels. Add a draft with a unique ID and `is_active=false`.
After building, inspect `prod_core.view_classification_rule_preview` for historical
matches, overlaps and changes. It flags manual labels, excludes manually
edited descriptions and includes dates
before activation. Enable the rule and rebuild after checking the preview.
The existing fallback order applies when no explicit rule wins.
For generic marketplace names such as WILDBERRIES and Ozon, learned rules
never copy a product name or subcategory to another payment. Item descriptions
and individual manual labels remain available for product classification.

1. Edit the tab-separated [category mapping](../transform/dbt/seeds/mappings/seed_map_transaction_category.csv).
   Dagster builds it as `prod_meta.map_transaction_category`. Each source name
   has one English default. For example, Супермаркеты maps to Grocery and
   Рестораны maps to Restaurants. Unmapped names pass through. A missing
   category and the legacy Uncategorized label use `NONE` in the warehouse.
   Google Sheets leaves missing expense types, categories and subcategories
   blank. The exporter preserves descriptions and comments verbatim.
2. `prod_meta.map_transaction_description` matches the original platform and
   description. A nonempty category here takes priority. A supermarket purchase
   with a Coffee override becomes Coffee. The description mapping also supplies
   SubCategory and the edited description independently.

Rebuild the integration mart after editing the mapping. The next Drive export
includes the entire reporting period. Existing Sheets rows require a separate
category update because the regular exporter only appends rows.

## Rebuild outside Dagster

Run from the repository root with the desired DuckDB file selected. The
first refresh requires network access. Rebuilding with all prices cached
does not request new quotes.

```bash
export DUCKDB_PATH="$PWD/data/warehouse/analytics.duckdb"
poetry run dbt run --project-dir transform/dbt --profiles-dir transform/dbt/profiles --select imart_bind_transaction_legs
poetry run python -m src.exchange_rates
poetry run dbt build --project-dir transform/dbt --profiles-dir transform/dbt/profiles --select seed_map_transaction_category imart_bind_transaction_legs imart_bind_transactions
```

## Backlog

- [Measure execution costs](exchange-execution.md)
- [Classify cash flows](cash-flow-classification.md)
