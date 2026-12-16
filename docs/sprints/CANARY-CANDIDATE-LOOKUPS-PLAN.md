# Reduce candidate lookup time in live discovery

Three local runs checking 2,000 known synthetic packet IDs in a temporary
SQLite ledger took 653 to 1,017 ms when opening a connection per key. Reading
the keys once and testing membership took 1.0 to 1.3 ms. This comparison only
measures lookup time. Market history can still exhaust the shared five seconds.

Read the immutable packet IDs once per discovery after activation filtering.
Close the read before fetching bars. Recheck misses for concurrent arrivals and
duplicates. Keep the existing insertion transaction, order, management priority,
deadline, cancellation, market data calls and E07/F00 rules. The key set grows
with the ledger and expires at the end of each discovery.

Verify connection count, exact matching, duplicates, concurrent insertion,
pre-activation skips and failure handling with fake broker tests. Run the full
Python gate and adversarial review before handoff. Deployment requires review
of the exact commit, green gates, merge and the usual runtime checks.
