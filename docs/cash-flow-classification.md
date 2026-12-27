# Task 7. Classify cash flows for spending reports

Status — backlog

Separate consumption from movements between owned accounts. Preserve the full
transaction history and the existing user categories.

## Work

- [ ] Classify each movement as `expense`, `income`, `internal_transfer`,
      `exchange` or `fee`. Flag ambiguous movements for review.
- [ ] Use source operation types, account ownership and transaction IDs to
      identify transfers. Do not infer ownership from equal amounts alone.
- [ ] Exclude both legs of internal transfers and trades from income and
      spending. Count separate fees once. Offset refunds against expenses.
- [ ] Aggregate signed amounts by month and currency. Show fees separately
      and expose the count and value of unresolved movements.
- [ ] Update the spending charts to use the classified totals and reconcile
      the underlying ledger by source and currency.

## Acceptance checks

- [ ] Funding Ozon with 1,000 RUB from T Bank and buying goods for 800 RUB
      produces 800 RUB of spending. A 200 RUB refund reduces it to 600 RUB.
- [ ] Moving assets between Telegram Wallet and Earn generates no income or
      spending. A yield payment counts as income.
- [ ] An exchange with a separate fee contributes only the fee to costs.
      Splitting a bank purchase into receipt items preserves its original total.
