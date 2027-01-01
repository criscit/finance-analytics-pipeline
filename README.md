# Finance Analytics Pipeline

## Which sources do I update this month?

**Banks only** — collect T-Bank and Bakai statements for accounts with activity.
**Crypto** — check Telegram Wallet, Bybit and Binance separately.
**WB and Ozon** — the monthly job collects both before crypto ingestion.
Set up the [desktop connection](#monthly-marketplace-collection) once.
Manual collection is still available via `make scrape`.

Open **`<FINANCE_DIR_HOST>/To Parse/`**. Each row gives the source folder.
Put each export in the named subfolder inside it.

| Source folder | For transaction history, add only activity since the last export | For current balances, refresh each position you track |
|---|---|---|
| `Bank/T-Bank/` | Statement CSV → `transactions/` | No balance input |
| `Bank/Bakai/` | Statement XLSX → `transactions/` | No balance input |
| `Crypto/Telegram/` | Wallet history → `general_transactions/`. Add `p2p_trades/` for P2P deals. | `assets/` and, if used, `earn/` |
| `Crypto/Bybit/` | Check `deposits/`, `withdrawals/`, `spot_orders/`, `convert_trades/`, `p2p_trades/` and interest in `earn_yield/`. | `assets/` and, if used, `earn/` |
| `Crypto/Binance/` | Check `spot_orders/`, `convert_trades/`, `p2p_trades/`, `fiat_orders/` and `fiat_payments/`. | `assets/` |

For example, Telegram Wallet history goes in
`To Parse/Crypto/Telegram/general_transactions/`. If you only updated Telegram
balances, you only need the snapshot files. A platform can still hold assets
even if you made no trades this month.

Check the latest `transacted_at` for each `platform_name` in
`<FINANCE_DIR_HOST>/Results/transactions.csv` against your account history. Cover any missed months.
Check each activity type separately because a recent deposit does not prove that
the trade history is complete. See [statement formats](#transaction-history),
[balance formats](#current-balances) and [excluded inputs](#inputs-outside-the-two-reports).

## Selected FNS receipts

Run `make scrape-fns` separately after `make fetch-install`. Sign in to
«Мои чеки онлайн» in the project Chrome window if prompted. Edit
`data/fns_sellers.csv` to choose sellers by exact cash register owner INN.
The collector reads list pages from January 1, 2026 and requests item details
only for matching receipts. It replaces `Scraped/FNS/items.csv` under the
finance root after a complete run. The file has one row per fiscal item.
The receipt total repeats on every line. Advance payments and final settlements
may describe the same purchase. Keep these records separate from bank expenses
until reconciled. This export does not run with `make monthly`.

Run `make build-fns` to validate the saved CSV, archive it by content hash,
replace `prod_raw.fns_items` and build `fns_items` in `prod_stg`, `prod_core`
and `prod_mart`. Repeating the same snapshot skips raw ingestion.
The job stops at mart and does not export to Sheets.

Use `receipt_item_bk` for line identity and `receipt_bk` for receipt totals.
`item_amt_rub` is the fiscal line value. Filter by `operation_kind` and
`payment_stage` to inspect refunds, including refunds of prepayments.
`settled_item_amt_rub` signs final purchases negative and final refunds positive.
It excludes advances and prepayments, including their refunds, and measures
goods value independently of when the bank processed the payment.

### T-Bank receipt enrichment

`prod_mart.t_bank_transactions_enriched` reads only the T-Bank and FNS core
tables. The original bank mart remains available for reconciliation.
Add exact bank descriptions by INN to the tab-separated
`transform/dbt/seeds/mappings/fns_merchant_map.csv` and run `make build-fns`.
The integration view reads the enriched mart directly.

Purchases require a full settlement on the same Moscow calendar day.
Refunds also accept a full prepayment return and a next-day bank credit.
Only one-to-one matches with exact RUB totals and named items replace bank
rows. The original timestamp and category apply to every line. Cashback is
allocated by line value with the rounding remainder on the largest item.
Use `bank_transaction_bk` to group lines back into a bank transaction.
Previously exported rows in Sheets require separate reconciliation.

## Monthly marketplace collection

After the one-time setup below, run **`make monthly`** from the project root.
It starts a one-off Docker worker and runs the full job, including CSV and
Google Sheets exports, the Obsidian copies and archiving. No separate `make scrape` or `make up` is needed.

On the Linux desktop, run `make fetch-install` and `make install-marketplace-socket`
from the project root. Repeat the socket installation if the project or Poetry
environment moves. The systemd user socket lives in the existing Dagster home
mount. It starts the collector on demand in the signed-in desktop session.
Keep Google Drive mounted and Chrome available. WB requires a visible session.
Resolve any authentication prompts in Chrome. The host job times out after 45 minutes.

`monthly_full_pipeline` starts with `scrape_marketplaces` (WB then Ozon),
followed by `ingest_t_invest`, `ingest_crypto`, `ingest_marketplace` and `ingest_bank`.
Each marketplace starts at `FINANCE_REPORT_START_DATE` on first load. Later runs
refresh from midnight seven days before its latest stored operation, bounded by
the report start date. Older DuckDB rows are included in the snapshot. Run
`make scrape-wb` or `make scrape-ozon` to reread the entire report period.
Only the two CSVs returned by this run are staged from `Scraped/Marketplace/`
to `To Parse/Marketplace/` after both pass validation. Existing verified WB Club
wallet splits are retained for the same receipt, date and full price.
A failed scrape stops the run before ingestion. Check
`systemctl --user status finance-marketplace.socket` and
`journalctl --user -u 'finance-marketplace@*'`. The standalone build reads
existing files without starting a browser.

## Scrape Ozon and WB

Run on the host from the repository root. Install dependencies once with
`make fetch-install`. The first run starts Chrome with the persistent profile
`data/browser_profile`. Sign in there if needed. Later runs reuse Chrome on
`127.0.0.1:9224`. WB requires visible Chrome. Any run that includes WB rejects
`--headless` before opening the browser. For a hidden Ozon run, close the
marketplace browser and run `poetry run python -m scripts.fetch --sources ozon --headless`.

| Command | CSV under `<FINANCE_DIR_HOST>/Scraped/Marketplace/` |
|---|---|
| `make scrape-wb` | `WB/transactions/wb_YYYYMMDD_HHMMSS.csv` |
| `make scrape-ozon` | `Ozon/transactions/ozon_YYYYMMDD_HHMMSS.csv` |
| `make scrape` | Both files in one browser session |

Check for a `Saved ->` line per source. A missing file returns a nonzero exit code.
WB infers missing years from the newest-first wallet history.
Both `make fetch` and `make fetch-only` are aliases for `make scrape`.
None of these commands starts Dagster. Download T-Bank statements manually.

### Reading the WB and Ozon CSVs

Use one v2 snapshot per marketplace. Run `make scrape-wb` or `make scrape-ozon`
if the CSV lacks `cash_flow_rub`. Earlier Ozon files also omitted refunds.

- Purchases have one row per available receipt line. A payment without item
  details has one row. On WB, `item_amt_rub` already includes the quantity.
  WB's `op_id` can be empty for direct payments. On Ozon, `operation_id` and
  `order_item_num` together identify a row.
- A refund keeps its own date and positive amount. The original purchase stays
  intact. A refund amount alone cannot identify which product was returned.
  WB credits do not reuse purchase receipts.
- Sum `cash_flow_rub` for cash movement. The signed `order_amt_rub` repeats
  on every item. If the prices add up to the debit, each item carries its
  share. Otherwise the first row carries the entire debit and the others
  carry zero. Failed attempts count as zero. Exclude top-ups when calculating
  spending on purchases.

### Optional Ozon Bank PIN on Linux

Set `OZON_PIN_BACKEND=keyring` in the project `.env`. Store or replace the PIN
at the hidden prompt using the desktop Secret Service keyring.

```bash
/usr/bin/keyring -b keyring.backends.SecretService.Keyring set finance-analytics-pipeline ozon-bank-login
```

The default marketplace profile attempts PIN entry once per run on the Ozon Bank
login form. Complete SMS verification yourself. If the PIN prompt remains, check
the account before restarting. Clear `OZON_PIN_BACKEND` to disable autofill.

## Monthly run

1. Open `.env` in the repository root and find `FINANCE_DIR_HOST`. This is the finance
   folder on your computer. Resolve relative paths from the repository root.
   [First setup](#first-setup) covers Docker and Google Sheets.
2. Collect the exports listed above for the sources you want to update. On an existing warehouse,
   you can leave unchanged sources alone. Finish copying or syncing before the run.
3. [Run the build](#run-the-pipeline) and check the ingestion counts. Choose CSV only,
   CSV plus Sheets, or the full monthly job with archiving.
4. Open `<FINANCE_DIR_HOST>/Results/transactions.csv` or `<FINANCE_DIR_HOST>/Results/assets.csv` in the reports folder.
   Check the platform, dates and amounts before running separate maintenance.

**Example — update T-Bank spending.** If `FINANCE_DIR_HOST=/home/me/Finance`,
save the original semicolon-separated statement as
`/home/me/Finance/To Parse/Bank/T-Bank/transactions/2026-11.csv`.
Run `build_finance_data_pipeline`, then `export_pipeline` for Drive, Sheets and Obsidian.
Check the T Bank rows in `<FINANCE_DIR_HOST>/Results/transactions.csv`.

## Transaction history

Set `FINANCE_REPORT_START_DATE` in `.env` to the first included date for
transaction CSV and Sheets exports. DuckDB retains the full history. See the
[Spendings report](docs/spendings-report.md) for currency conversion, manual
comments and how to rebuild the report.

Use the original export with its header and column order intact. CSV files use UTF-8.
Click an export name for its exact column positions and parsing rules. A matching
filename alone does not guarantee that the contents will parse.

| Export to download | Destination under `To Parse/` | File pattern | Separator |
|---|---|---|---|
| [Bakai transactions](data/contracts/bakai_transactions.yaml) | `Bank/Bakai/transactions/` | `*.xlsx` | Excel |
| [Binance convert trades](data/contracts/binance_convert_trades.yaml) | `Crypto/Binance/convert_trades/` | `*.csv` | Comma |
| [Binance fiat orders](data/contracts/binance_fiat_orders.yaml) | `Crypto/Binance/fiat_orders/` | `*.csv` | Comma |
| [Binance fiat payments](data/contracts/binance_fiat_payments.yaml) | `Crypto/Binance/fiat_payments/` | `*.csv` | Comma |
| [Binance P2P trades](data/contracts/binance_p2p_trades.yaml) | `Crypto/Binance/p2p_trades/` | `*.csv` | Comma |
| [Binance spot orders](data/contracts/binance_spot_orders.yaml) | `Crypto/Binance/spot_orders/` | `*.csv` | Comma |
| [Bybit convert trades](data/contracts/bybit_convert_trades.yaml) | `Crypto/Bybit/convert_trades/` | `*.csv` | Comma |
| [Bybit deposits](data/contracts/bybit_deposits.yaml) | `Crypto/Bybit/deposits/` | `*.csv` | Comma |
| [Bybit Earn yield history](data/contracts/bybit_earn_yield.yaml) | `Crypto/Bybit/earn_yield/` | `*.csv` | Comma |
| [Bybit P2P trades](data/contracts/bybit_p2p_trades.yaml) | `Crypto/Bybit/p2p_trades/` | `*.csv` | Semicolon |
| [Bybit spot orders](data/contracts/bybit_spot_orders.yaml) | `Crypto/Bybit/spot_orders/` | `*.csv` | Comma |
| [Bybit withdrawals](data/contracts/bybit_withdrawals.yaml) | `Crypto/Bybit/withdrawals/` | `*.csv` | Comma |
| [T-Bank transactions](data/contracts/t_bank_transactions.yaml) | `Bank/T-Bank/transactions/` | `*.csv` | Semicolon |
| [Telegram general transactions](data/contracts/telegram_general_transactions.yaml) | `Crypto/Telegram/general_transactions/` | `*.csv` | Semicolon |
| [Telegram P2P trades](data/contracts/telegram_p2p_trades.yaml) | `Crypto/Telegram/p2p_trades/` | `*.csv` | Comma |

- **Bakai** — keep the full workbook. The reader skips 16 rows before the header
  and removes six footer rows after cleaning. The first worksheet's `B7` cell
  supplies the account currency (KGS or USD). Keep this cell intact even if
  you rename the file. The loader rejects an unknown or missing currency.
- **History files** — put each new period in its own file. Multiple pending files
  in one folder are merged. Prefer non-overlapping periods. The ingestion ledger
  checks file contents globally, so renaming an identical file will not reload it.
- **Telegram P2P** — the archive step recognizes
  `p2p-order-history_YYYY-MM-DD_YYYY-MM-DD.csv` and can delete shorter exports
  with the same start date. Keep an independent copy if you need the originals.

## Current balances

Supply one complete snapshot per account type you want to refresh. If multiple files
match in one folder, only the **last filename in alphabetical order** is selected.
Use a consistent prefix and zero-padded dates, e.g. `assets_2026-11-30.csv` and
`assets_2026-12-31.csv`. Modification time does not decide which file wins.

| Export to download | Destination under `To Parse/` | File pattern | Separator |
|---|---|---|---|
| [Binance balances](data/contracts/binance_assets.yaml) | `Crypto/Binance/assets/` | `*.csv` | Comma |
| [Bybit balances](data/contracts/bybit_assets.yaml) | `Crypto/Bybit/assets/` | `*.csv` | Comma |
| [Bybit Earn positions](data/contracts/bybit_earn.yaml) | `Crypto/Bybit/earn/` | `*.csv` | Semicolon |
| [Telegram balances](data/contracts/telegram_assets.yaml) | `Crypto/Telegram/assets/` | `*.csv` | Semicolon |
| [Telegram Earn positions](data/contracts/telegram_earn.yaml) | `Crypto/Telegram/earn/` | `*.csv` | Semicolon |

For Bybit, put the current Earn position in `earn/` and income events in
`earn_yield/`. To refresh both reports, supply both exports. An unchanged platform
can still show its previous balance in the combined report.

## Inputs outside the two reports

| Export to download | Destination under `To Parse/` | File pattern | Separator |
|---|---|---|---|
| [Bybit internal transfers](data/contracts/bybit_internal_transfers.yaml) | `Crypto/Bybit/internal_transfers/` | `*.csv` | Comma |

- **Bybit internal transfers** have a [separate mart](transform/dbt/models/marts/bybit/mart_load_bybit_internal_transfers.sql).
  Neither combined report includes them.
- [Ozon](data/contracts/ozon_transactions.yaml) and [WB](data/contracts/wb_transactions.yaml)
  use full snapshots. Put one complete v2 CSV per source in
  `To Parse/Marketplace/WB/transactions/` or `To Parse/Marketplace/Ozon/transactions/`
  and run `ingest_marketplace`. The selectors `run_wb_transactions` and
  `run_ozon_transactions` rebuild staging, core and mart tables. Run
  `build_imart_models` after both marts pass to refresh rates. The unified export reads
  `prod_integration_mart.view_transactions` for banks, crypto, WB and Ozon.
  Marketplace rows use signed wallet amounts. Exclude internal transfers
  and top-ups when calculating spending. Balances use
  `prod_integration_mart.view_assets`.

## Run the pipeline

From the repository root, run `docker compose up -d`. Open
[Dagster](http://localhost:3000) and check that another run is not writing to DuckDB.
For a job, open **Jobs**, choose its name and launch it. For individual assets,
select only the listed names in **Assets** and materialize them.

| Goal | What to run, in order | Effect |
|---|---|---|
| Load new files and inspect the warehouse | `build_finance_data_pipeline` | Scans all three input trees, checks raw data, builds dbt models and checks marts. Leaves CSVs and Sheets unchanged. |
| Update only the transactions CSV after the build | `build_imart_models` → `export_csv_snapshot` | Writes `<FINANCE_DIR_HOST>/Results/transactions.csv`. |
| Update only the balances CSV after the build | `build_imart_models` → `export_assets_csv_snapshot` | Writes `<FINANCE_DIR_HOST>/Results/assets.csv`. |
| Publish both CSVs and both Sheets after the build | `export_pipeline` | Rebuilds the combined views, updates Drive and Sheets, then copies the tabs to Obsidian. |
| Refresh the vault after editing Sheets | `make export-obsidian` | Runs the `export_obsidian` job alone. Refreshes Assets, current and previous calendar year transactions and P&L events. |
| Archive inputs after verification | `maintenance_pipeline` | Moves processed inputs into `Archive/` with the same folder structure. |
| Run all stages in one go | `monthly_full_pipeline` | Collect WB and Ozon → build → Drive and Sheets → Obsidian → maintenance. |

**Before running maintenance**, check the contents of every `assets/` and `earn/`
folder. Maintenance moves all files there, including snapshots skipped by ingestion.
The full monthly job includes this step. For a first run, use the separate jobs so
you can inspect results before archiving.

The [monthly schedule](orchestration/repo.py) is `0 6 1 * *` (06:00 UTC on the first
day of each month). Check **Schedules** in Dagster for activation and the next tick.
Keep the service running if you rely on the schedule.

For a manual build from the terminal, the equivalent command is

```bash
docker compose exec -T etl-dagster-dbt-worker \
  dagster job execute -m orchestration.repo -j build_finance_data_pipeline
```

Replace the job name with `export_pipeline` or `maintenance_pipeline` as needed.

## Verify the update

| Check | Where to look |
|---|---|
| Files recognized | In the Dagster run, inspect `ingest_crypto`, `ingest_marketplace` and `ingest_bank` for ingested, skipped, unsupported and error counts. |
| Correct model ran | In `build_dbt_models`, look for the selector matching the contract, e.g. `run_t_bank_transactions`. |
| Drive CSV contents | Both files in `Results/` are complete DuckDB exports with native column names. Transactions use the configured start date. |
| Previous export | Technical CSVs and manifests live in `<FINANCE_DIR_HOST>/Archive/Bank/Exports/YYYYMMDD/`. Annual transaction files stay in `Results/Archive/`. |
| Obsidian | `<FINANCE_OBSIDIAN_DIR_HOST>/assets.csv` mirrors Assets and `current_year_transactions.csv` mirrors Spendings, including manual rows and evaluated formulas. Make edits in Sheets. |
| Google Sheets | Transactions append only rows newer than each platform's latest timestamp already in the sheet. Assets replace rows tagged `finance-analytics-pipeline` when the export has data. |

**Missing or stale data**

- **Nothing was ingested.** Confirm the two folder levels after `Bank/`, `Crypto/`
  or `Marketplace/`, the lowercase extension, the filename pattern and separator.
  Extract ZIPs first. A PDF statement cannot be ingested. Files must stay the same
  size for eight seconds. Check the logs for an already ingested MD5.
- **The build succeeded but the CSV is old.** Run the relevant export step.
  The build selects tables with ledger entries from the last 24 hours. An older
  table may need its [dbt selector](transform/dbt/selectors.yml) run explicitly.
- **An export fails on a missing table.** Both integration views build together.
  A fresh warehouse needs the referenced source marts, even for a single CSV.
  Check the missing relation against the [transactions](transform/dbt/models/integration_marts/imart_bind_transactions.sql)
  and [assets](transform/dbt/models/integration_marts/imart_bind_assets.sql) SQL.
- **A backfill appears in CSV but not Sheets.** Compare the platform's latest
  timestamp in Sheets with the backfilled rows. Older or equal timestamps are
  skipped. Repeating the export will not append those rows.

## First setup

1. Install Docker with Compose. From the repository root, copy
   [env.example](env.example) to `.env` if you do not already have one.
2. Set `FINANCE_DIR_HOST` to an existing host directory accessible to Docker.
   Use forward slashes on Windows, e.g. `G:/Finance`. Keep
   `FINANCE_DATA_DIR_CONTAINER=/app/data/finance`. The two paths are the same
   folder on opposite sides of the [Docker mount](docker-compose.yml).
   Create the vault directory and set `FINANCE_OBSIDIAN_DIR_HOST` to its path,
   e.g. `../../../obsidian/goals/Finance Reports/src`. Compose mounts that
   directory at `/app/obsidian`. Drive exports use the existing finance mount.
3. For Sheets, put the service account JSON in `data/credentials/`, set
   `GOOGLE_SA_JSON_PATH` to its path under `/app/data/credentials/`, set
   `FINANCE_GOOGLE_SPREADSHEET_ID` and give the service account edit access.
   Configure the history tab and table via `FINANCE_HISTORY_GOOGLE_SHEET_NAME`
   and `FINANCE_HISTORY_GOOGLE_TABLE_NAME`. Configure the assets tab and table via
   `FINANCE_ASSETS_GOOGLE_SHEET_NAME` and `FINANCE_ASSETS_GOOGLE_TABLE_NAME`. Keep credentials and `.env` out of Git.
4. Run the following commands. Use `docker compose up -d` again after changing
   the environment or mounts so Compose can recreate the service.

```bash
docker compose config --quiet
docker compose up --build -d
docker compose ps
docker compose exec -T etl-dagster-dbt-worker ls -la /app/data/finance
```

The warehouse lives at `data/warehouse/analytics.duckdb` with the example
configuration. Keep original statements outside the repository. The pipeline
can replace raw tables on fresh loads, and `data/raw/` is a Parquet cache.

## Where to change the pipeline

| Change | Files to inspect |
|---|---|
| Input format or column order | [YAML contracts](data/contracts/) and [reader](src/datacontract_io/readers.py) |
| Folder scanning, merging or snapshot selection | [Dagster ingestion](orchestration/assets_ingest.py) and [ingestion service](src/ingestion/service.py) |
| Column names and types | [Column mapping seed](transform/dbt/seeds/mappings/transactions_column_map.csv) and [staging models](transform/dbt/models/staging/) |
| Business rules or balances | [Core models](transform/dbt/models/core/), [snapshots](transform/dbt/snapshots/) and [marts](transform/dbt/models/marts/) |
| Which sources appear in each report | [Integration views](transform/dbt/models/integration_marts/) |
| Quality checks | [Dagster checks](orchestration/assets_quality_ge.py) and [Great Expectations setup](orchestration/quality_gx/) |
| Output destinations and archiving | [CSV](orchestration/assets_export_csv.py), [transactions sheet](orchestration/assets_export_sheets.py), [assets sheet](orchestration/assets_export_assets_sheets.py), [Obsidian](orchestration/assets_export_obsidian.py) and [maintenance](orchestration/assets_maintenance.py) |

For a new source, match the folder pair to the contract stem, e.g.
`T-Bank/transactions` → `t_bank_transactions.yaml`. Add the source definition,
mapping, models and a matching `run_<contract_stem>` [selector](transform/dbt/selectors.yml)
before placing files in the live input tree. Add the mart to the relevant combined
view and check its quality rules.

For local development use Python 3.11 or 3.12 and `poetry install --with dev`.
Run `poetry run pytest` for tests and `poetry run ruff check .` for linting.
See the [Makefile](Makefile) for additional commands.
