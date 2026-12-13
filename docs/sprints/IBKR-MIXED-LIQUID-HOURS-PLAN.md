# Recover live management from mixed IBKR hours

The live Gateway returned the documented 21:00–20:00 extended trading interval
as the final row of both SPY `TradingHours` and `LiquidHours`. The latter
otherwise contained the expected regular sessions. Together with the already
recognized future holiday projection errors, this prevents reconciliation and
the scheduled management of existing holdings.

- Retain the strict validator on the ordinary path. In complete native projection
  recovery, recognize the exact appended interval only beyond the required
  near-term evidence and when the other field corroborates its identity.
- Validate all remaining regular rows, keep the raw hashes and extended row
  in the receipt, and use the existing management-only mode. Use the published
  regular session bounds and the existing account, order, and dispatch checks.
- Replay the observed shape and nearby failures offline. Recheck the deployed
  candidate against the fresh Gateway response without invoking the live runner.
  Require Ruff, strict mypy, pytest, independent review, and exact-commit CI
  before merging and deploying.
- After deployment verify reconciliation, fresh successful cycles, hidden task
  and process, and the installed revision. An unattributed closure preserves
  the missing execution evidence and must not invent a fill or P&L.

The Gateway vendor upgrade is a separate shared-service operation. Recheck the
calendar after that cutover to see whether the broker still emits the mixed row.
