# Monthly pipeline performance

## Implemented changes

1. Read statements, scraper files and archives from local storage. Check MD5 against the ingestion ledger. Wait eight seconds only for recently modified files. Reuse a digest within the run while file size and modification time match.
2. Update annual XLSX workbooks directly from DuckDB in `build_imart_models`. Skip unchanged books. DataviewJS reads the selected years and caches worksheets by file version.
3. Removed Google Sheets writes, CSV snapshots, the separate Obsidian export and snapshot cleanup. Those five export steps took 00:51.18 in the baseline run.

## Verification

The local export covered 4,608 transactions, 629 PnL events and 60 assets across five workbooks. A repeat run preserved all five modification times.

Bank and crypto ingestion took 22:41.64 combined (55.38%) with zero new files. A full monthly rerun on identical inputs is pending. Compare step times, total duration and row counts to measure the speedup.

## Baseline Dagster timings · 2027-01-01 · UTC

Run `50a01335-5ad8-41d2-a107-9cdea773a351` · SUCCESS

| Step | Time (mm:ss.ss) | Share of run |
| --- | ---: | ---: |
| `scrape_marketplaces` | 04:45.86 | 11.62% |
| `ingest_t_invest` | 00:01.20 | 0.05% |
| `ingest_crypto` | 12:51.58 | 31.38% |
| `ingest_marketplace` | 03:38.41 | 8.88% |
| `ingest_bank` | 09:50.06 | 24.00% |
| `run_ge_raw_checkpoints` | 00:01.04 | 0.04% |
| `build_dbt_models` | 01:27.65 | 3.56% |
| `run_ge_mart_checkpoints` | 00:00.55 | 0.02% |
| `build_imart_models` | 00:27.84 | 1.13% |
| `export_assets_to_google_sheets` | 00:05.33 | 0.22% |
| `export_to_google_sheets` | 00:06.19 | 0.25% |
| `export_obsidian` | 00:02.21 | 0.09% |
| `export_assets_csv_snapshot` | 00:18.85 | 0.77% |
| `export_csv_snapshot` | 00:18.60 | 0.76% |
| `pipeline_maintenance` | 06:18.83 | 15.41% |
| **Full run including Dagster overhead** | **40:59.09** | **100%** |
