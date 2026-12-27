# Task 6. Measure exchange execution costs

Status — backlog

Build `prod_mart.exchange_execution` for exchanges and trades. Keep the detailed
rates out of Spendings. Report one row per trade or fill, with a stable source
key, platform, execution timestamp, currencies, gross amounts and fee currency.

## Work

- [ ] Link both legs using source trade IDs. Exclude deposits, withdrawals,
      transfers and yield. Flag incomplete pairs.
- [ ] Express both rates in units of the received currency per unit sold.
      Compute the execution rate from gross amounts. Record the benchmark source,
      quote timestamp and maximum acceptable quote age.
- [ ] Use a contemporaneous quote for the same pair. Leave the benchmark and
      execution cost null when no suitable quote exists. Daily closes cannot
      measure execution quality.
- [ ] Calculate the shortfall as the amount sold times the benchmark rate
      minus the gross amount received. Convert the shortfall and fees to USD
      at execution time. Add fees exactly once, including fees in a third asset.
- [ ] Summarize costs by year, platform and pair with coverage counts.

## Acceptance checks

- [ ] Selling 100 units at 1.98 against a 2.00 benchmark yields a shortfall of
      2 units of the received currency before fees. Better execution yields a
      negative shortfall.
- [ ] Test inverse quotes, net versus gross amounts, missing prices and repeated
      timestamps. Reconcile both legs and fees with source totals.
