# Commission evidence for live canary fills

## Outcome

Only record a USD commission when every execution for the filled order has a matching
report. The initial ib_async report contains zero with an empty execution ID. Summing
it can turn a pending callback into a permanent zero or a partial total.

## Constraints

- Treat pending reports, missing or ambiguous evidence and partially filled orders
  (including cancelled remainders) as unknown (SQL NULL). Preserve reported zero
  and signed USD amounts. A partial fee could otherwise become permanent.
- Preserve order visibility, protection, reconciliation state, and preflight gates.
  Do not wait for reports or make additional broker calls.
- Keep existing history intact. Open entries can acquire late fees through normal
  reconciliation. Closed rows retain unknown fees when reports arrive after closure.
  Future reports of net results must exclude incomplete rows and disclose the
  missing count. This change adds no reporting or historical reconciliation.

## Verification and handoff

Exercise pending, complete, incomplete, duplicate, mismatched, and malformed broker
callbacks and the ledger transitions using offline fixtures. Run Ruff, strict mypy,
pytest and independent review. Review and deployment remain subject to the repository
gates. This change cannot establish missing historical execution prices or fees.
