# Diagnose rejected SPY contract hours

The canary reported hours disagreements for Sunday, December 13 and Sunday,
December 20, 2026. Its error messages lacked the broker interval. A fresh
read-only check on December 16 produced a different response that qualified
for management only. The earlier cause remains unknown.

Keep each failure closed. Preserve the reason and date, report parsed Eastern
session boundaries or CLOSED, and flag whether both hours fields end with
the disputed row. Include a digest of bounded LiquidHours on disagreement,
malformed data or missing coverage. Never print raw broker fields. Use the
published early closes across both calendar years in the mixed-hours guard.
The sole 2027 early close already falls between a holiday and a weekend.

Verify synthetic Sunday, overnight, closure, malformed and missing rows,
and retain existing management and entry tests. Require Ruff, strict mypy,
pytest, independent review and reviewed CI before shipping. After deployment,
check the hidden worker, fresh cycles and broker reconciliation. On recurrence,
compare the reported interval with the published calendar before considering
any separately authorized change to the gate.
