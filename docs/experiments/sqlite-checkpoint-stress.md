# SQLite checkpoint crash and concurrency stress plan

## Added validation

The stress suite supplements the basic restart tests with:

- Two independent SQLite connections racing to update the same checkpoint version.
  Exactly one compare-and-swap update may win; the other must receive a
  `CheckpointConflictError`.
- An injected failure between the checkpoint row write and deduplication receipt
  insert. The transaction must roll back both writes.
- Twenty close/reopen cycles with monotonically increasing checkpoint versions
  and event cursors.
- A CI benchmark over 100, 1,000, and 5,000 payload-free checkpoint records.
  It verifies every record after writing and reports database size plus p50/p95
  save and load latency.

## Interpretation

The benchmark is a single-process SQLite microbenchmark on a shared CI runner.
Its timings are environment-dependent and must not be presented as production
capacity or compared across unlike runners without controls. It is intended to
surface gross scaling regressions and preserve a reproducible run record.

The tests exercise process-style close/reopen and transaction rollback through
SQLite's API. They do not emulate sudden power loss, kernel failure, filesystem
corruption, or storage-controller behavior. The concurrency test uses two
connections in one process; it does not establish multi-host coordination.

## Existing guarantees remain bounded

SQLite is local, single-host persistence. Optimistic version checks prevent
stale checkpoint writers from silently overwriting one another. The final
checkpoint and local deduplication receipt share a transaction. This does not
make external delivery side effects atomic and does not provide distributed
exactly-once delivery, consensus, replicated durability, or high availability.
