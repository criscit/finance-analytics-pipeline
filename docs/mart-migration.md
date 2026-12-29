# Mart migration

Work on `dev`. Validate each step against a private copy of DuckDB.
Keep account data, personal rules and Sheets snapshots outside Git.

1. **Reconcile history.** Snapshot Spendings, Assets, existing description rules
   and report views. Compare the same dates by source, preserve duplicates and
   record manual rows and unresolved differences.
2. **Build shared mappings.** Define category and optional subcategory pairs with
   nullable default expense types. Match source operations and descriptions by
   priority. Apply private overrides by movement ID first. Flag ties for review.
3. **Identify movements.** Keep stable source IDs through every mart. Include the
   leg or receipt item in the key. Verify uniqueness and stability on reruns.
4. **Build transaction marts.** Load native movements, refresh exchange rates,
   then classify and value each movement in RUB and USD. Reuse dbt logic across
   sources. Keep cash flow roles separate from expense types.
5. **Simplify integration views.** Only project named columns and combine
   compatible marts with `UNION ALL`. Move joins, rules and DDL upstream.
   Update Dagster dependencies and dbt selectors together.
6. **Deferred task** — [ ] Move Assets classification into a lookup table keyed
   by platform, account type and instrument. Preserve the TRES account rule.
   Compare positions and totals with the existing Assets report.
7. **Move P&L calculations into marts.** Reconcile positions, accrued interest and fees.
8. **Switch exports.** Remove classification from Python. Preserve the nine
   Spendings columns, comments and manual entries.
9. **Publish new movements only.** Include late arrivals by stable ID. Keep
   existing classifications and annotations in Sheets. Handle rare corrections manually.
10. **Reconcile reports.** Compare row counts, amounts and labels before publishing.

Before switching, compare row multiplicities, native amounts, RUB/USD totals,
manual classifications and P&L by source and month. Run the export twice on a
copy and verify that the second run produces no changes. Restore the previous
views and snapshots if reconciliation fails.

## History and movement IDs

Keep the private `t_bank_recovery.csv` beside DuckDB when migrating or rebuilding.
Without it, only statement history is loaded. Use Moscow wall time, category_nm,
description, signed transaction_amt and transaction_currency_cd. Retain source_file,
source_line and source_sha256 for audit. A successful statement row matching time,
amount, currency and description supplies the original bank details on rebuild.

Use `movement_id` in both transaction views for overrides. Its inputs are the
source, business key (including the receipt item where applicable) and movement
leg. Grouped Binance fills use fill key, time and coin. Keep the ID internal.

## Shared mappings

Run `poetry run python scripts/snapshot_transaction_labels.py SNAPSHOT DATABASE OUTPUT --since YYYY-MM-DD`
once against the original Spendings JSON and matching warehouse. Keep the output
as private `transaction_overrides.csv` beside DuckDB. Compare duplicate movements
by displayed description and stop on ambiguity. Preserve intentional blanks.

Build `transaction_overrides`, `dim_transaction_category` and `transaction_rules`.
Movement overrides win, then repeated platform + source category + description,
then existing platform + description mappings, then source category defaults.
Conflicting top matches set `needs_review`. For a known subcategory, infer the
expense type from a single distinct reviewed type for that pair. Ignore blank
types when counting votes. Keep conflicting pairs open for review.
Use `Wealth` for Income and Crypto Yield, and `Needs` for Grocery Supermarket.

## Publishing

Run the native movement and transaction leg views before refreshing exchange
rates, then build the `build_reports` selector. The reporting mart displays
`NONE` for blank Expense Type, Category and SubCategory, including manual rows.
Retain nullable labels in core for default inference.

Keep the private `spendings-*.json` ledger beside DuckDB. The first export
matches visible timestamps, platforms and signed amounts with multiplicity.
Subsequent runs check published IDs before adding late arrivals. Review changed
amounts or missing published rows before retrying. Existing annotations stay
in Sheets. The movement ID is never appended as a tenth visible column.
