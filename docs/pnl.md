# Instrument P&L

The integration build imports two optional UTF-8 CSV files beside analytics.duckdb.
The local directory is data/warehouse. Keep the header, use decimal points and ISO dates.
The files are private and ignored by Git. Run the existing export job or, for a local
refresh without publishing Sheets, run this from the repository root.

```bash
DUCKDB_PATH="$PWD/data/warehouse/analytics.duckdb" poetry run python -m src.exchange_rates
```

After importing rates, rebuild the reporting marts with the integration views.
Use the worker when Docker owns the database.

## manual_rates.csv

```csv
rate_dt,currency_cd,rate_rub
2026-01-05,USD,80
2026-01-05,KGS,0.92
```

Enter RUB per one unit. Include USD for every new date to avoid a CBR lookup
for conversion to USD. RUB is generated automatically. Preserve crypto symbol case.
Existing (date, currency) keys always win. Duplicate CSV keys reject the batch.
The cache stores the source and effective quote date. Current USD and open KGS
positions also need today's rate. Missing USD and KGS quotes use CBR. Other manual
fiat currencies require explicit quotes. A daily quote does not create a position.

## manual_fx_transactions.csv

```csv
trade_id,trade_dt,currency_cd,units,price_rub,fee_rub
001,2026-01-05,USD,100,81.5,20
002,2026-01-05,USD,-25,,0
```

Use a unique stable ID, sorted lexically in execution order within the day.
Positive units buy currency, negative units sell it. Enter actual RUB per unit
excluding fees. A blank price uses the daily quote and marks the result estimated.
Use positive RUB fees. Reusing an ID with changed values aborts the import.
Removing CSV rows does not delete history. Record an opening purchase for prior
holdings only if its date and basis are known. This separate ledger does not
duplicate bank movements in Spendings. Record all disposals to keep balances accurate.

## Read the report

```sql
select portfolio, instrument, transacted_at, side, quantity,
       realized_pnl_rub, realized_pnl_usd, cost_change_rub, cost_change_usd
from prod_integration_mart.view_pnl_events
order by portfolio, instrument, seq;
```

The report covers the full available history. FIFO allocates the oldest purchases
to sales. Realized P&L includes payouts, coupons and recorded yield less fees and
taxes. Unallocated holds charges without a ticker. Unrealized P&L uses the
latest holdings less remaining cost. Bond purchases and valuations include accrued
interest. Managed TRES uses the account value less RUB cash. Account taxes
are assigned to TRES once. The reconciliation test checks the FIFO result against
the account balance less net contributions.
The latest TRES event records reported cash minus summed payments. The dashboard
shows that difference separately and includes it once in realized P&L at the
current conversion rate. Execution prices and individual payments stay unchanged.
An integer share split is estimated only for unsold shares when the broker confirms unchanged total cost.

Crypto units are pooled across wallets. Opposite transfers net by symbol.
Unmatched transfers, unknown acquisitions, negative running balances or mismatched
snapshots suppress P&L. Trades use the fiat side first, then stablecoins, then the
outgoing asset at daily RUB value. Telegram net receipts exclude the embedded fee
from cost. Earn balances exclude cumulative distributions. Only recorded distributions
enter realized income. Inspect prod_integration_mart.view_pnl_events for individual events.

Check status before aggregating. Estimated rows include inferred splits or reference
prices. Missing quotes suppress unrealized P&L. Missing basis, missing history and
balance mismatch suppress both results. A sum ignoring NULLs covers only priced rows.

## Dual-currency FIFO and Obsidian

Each sale consumes the cost of the oldest available lots. Each lot uses the
USD rate on its purchase date. Proceeds, fees, taxes and payouts use their
own event dates. Open positions use the latest USD mark. Monetary fields use
_rub and _usd suffixes. The two columns represent alternative reporting currencies.
A missing historical rate leaves the affected USD result blank.

The PnL note groups pnl_events.csv by portfolio and instrument and reconciles each balance against assets.csv. The latest event carries supplementary exchange rates, broker and Earn inputs. Select a portfolio, currency and
ranking measure. Expand Transaction history to filter by instrument and side.
Quantities are signed. T-Invest uses broker execution prices and actual payments
including accrued interest. Separate fee and tax events remain separate.
The event list can show partial history even for assets excluded from rankings.
Transfers between crypto wallets are pooled and unmatched amounts are summarized.

For simultaneous crypto events, incoming units are processed first. Estimated
Telegram Earn income is the excess withdrawn above prior deposits, recognized
on withdrawal only when the observed history starts with a deposit. The single
ANTx allocation uses the net USDT subscription after refund, valued on allocation.
Its six-decimal wallet balance is checked at the displayed precision.

## Telegram Earn

TON and GRAM share one FIFO history under GRAM. Historical rates use the original
ticker. For truncated Telegram transfers the staging payload verifies the Earn
origin by timestamp, asset and amount. Recovered principal carries its existing
cost. Excess withdrawals use the cached unit price on the wallet receipt date.
The exports do not show each daily accrual.

Two first withdrawals match a simultaneous TON withdrawal in the corresponding
[Gold](https://telegra.ph/Terms--Conditions-TON--Gold-Earn-Campaign-07-24) and
[Stellar](https://telegra.ph/Terms--Conditions-TON--Stellar-Earn-Campaign-08-19)
campaigns. These inferred rewards stay estimated. Other first withdrawals without
a deposit remain unresolved.

Gifts and bonuses enter income and FIFO basis at the same daily RUB value on
receipt. An unavailable quote leaves the basis unknown. The dashboard flags
sub-unit differences as estimated for GOOGLx and ANTx (six decimal places)
and GRAM (eight). A missing share position cannot pass the tolerance check.

## Binance statement history

The integration build imports `binance_transaction_history_*.csv` from
`To Parse/Crypto/Binance` and `Archive/Crypto/Binance` before refreshing rates.
Keep the original statements for a rebuild from an empty warehouse.
For overlapping UTC days a full statement takes precedence over API rows
within the same operation family. Use complete days for manual exports.
Spot fills replace matching order summaries. Fees, campaign credits and
small-balance conversions enter P&L separately. Dates for valuation and
reporting use Moscow time. The API export covers configured spot pairs
and small-balance conversions only.

## Estimated balances

- BTC may differ by less than one satoshi per positive Bybit account after
  truncation. Apply this bound only to a Bybit-only holding matching the
  exported snapshot. Preserve the full FIFO quantities.
- For an open Walt Earn deposit without withdrawals, the principal must
  match the ledger. When APY and paid yield are positive and the Earn
  balance matches the entire position, include growth in unrealized P&L
  at the current mark. Remove the separately displayed yield from value
  to avoid counting it twice. No dated payout is inferred.
- Match a single Binance Spot RUB recovery to a single FDUSD distribution
  for the same user and UTC day. Use the actual RUB debit as estimated cost.
  The Binance balance export covers Spot and excludes Funding.
