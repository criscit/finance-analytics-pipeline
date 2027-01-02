# Annual finance reports

`make monthly` updates `Finance YYYY.xlsx`. The first run of a new Moscow calendar year moves last year's workbook to `Archive/`. Backfills update the matching year.

- **Spendings** keeps manual labels and comments. The hidden movement ID prevents duplicates. Leave it empty for manual entries. A conflicting ID or changed date, platform or amount stops the export.
- **Assets** refreshes rows tagged `finance-analytics-pipeline` in the current workbook. Other rows carry over. The latest USD rate in DuckDB supplies missing currency amounts and the valuation date.
- **PnL** contains that year's events. The investment views combine all years for cost basis.

DataviewJS reads the workbooks directly using the local SheetJS library. YoY reads two consecutive years. The dashboard caches worksheets by path, size and modification time. Close spreadsheet editors before exporting. A workbook lock or concurrent modification stops publication.
