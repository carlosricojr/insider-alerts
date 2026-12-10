# Attribute live auxiliary timeouts

The live worker reports intermittent five-second auxiliary overruns, including
during entry windows. On December 7 its approval read returned 1,357 signals in
48 ms and a separate read-only Gateway client fetched all 20 selected prior-day
shadow histories in about 1.01 seconds. That sample did not reproduce the stall.
Current cycle logs report the shared deadline without identifying the step.

Record the active auxiliary step, elapsed time, longest cumulative step, and deadline path
in the existing error. A synchronous stall can spend the budget before cancellation reaches
the next awaited call. Use in-memory timings and the existing log, metadata and disconnect
paths. Add no database writes, read retries, order behavior, market history
caching, or timeout changes. Preserve synchronous-overrun and cancellation
handling. Check both timeout paths with focused tests, then run the full gate and
exact-head review. Verify the custody rehearsal seals before installing a
revision with a different package fingerprint.
