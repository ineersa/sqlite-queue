# SQLite storage

The broker uses one asynchronous connection from the `ineersa/amp-sqlite3` fork. This package owns queue policy, SQL, and transaction boundaries. The driver owns SQLite execution, its child process, and internal IPC. There is no package-owned worker protocol, pipeline, or connection pool.

## Process model

`BrokerFactory` opens storage, verifies WAL and the selected synchronous mode, creates the schema, and constructs `Queue` with a fresh epoch. The notifier uses the factory's clock. Mutations sample wall-clock milliseconds inside the SQLite worker after transaction acquisition, using the operation's injected `QueueClock`.

The driver owns an exclusive serial operation executor on the writing connection. Each request runs a complete queue operation, including its transaction and outcome validation, in the worker. The broker has no outer storage mutex or operation pipeline. Contention and driver calls suspend fibers without blocking the broker's event loop. Sockets, WAIT timers, and signals remain available while SQLite runs. Transactions do not contain handlers or client socket I/O.

Readiness reports `storage_execution: "fabpot"` and the effective synchronous mode. It omits `persistence_pid` because the package does not supervise the driver's child. Driver failures stop service when a storage operation observes them. The broker does not independently monitor idle child exits or replace failed connections.

The package requires `amphp/process ^2.1.2`, including for downstream installs. Older 2.1.0 could close a process-exit pipe while retaining its disabled event-loop watcher. After the operating system reused that descriptor, destroying the old process handle could suppress a newer process's readiness notifications under libuv, leaving `join()` waiting even though the child had exited. This can affect long-lived embedded applications, not just tests. Upstream fixed the watcher lifetime in [amphp/process #85](https://github.com/amphp/process/pull/85); the minimum includes the follow-up wrapper-process fixes through 2.1.2.

## Cancellation and budgets

`BrokerFactory` gives storage startup one 10-second deadline covering connection acquisition, configuration readback, and schema setup. Failure closes the acquired connection before releasing lifetime locks. The factory's `storageOperationTimeoutSeconds` argument changes this budget and the serving-operation budget; it must be positive and finite.

Each storage-backed SEND, RECEIVE, ACK, REJECT, KEEPALIVE, and notifier eligibility lookup has its own overall 10-second deadline. It starts before waiting for serial-executor ownership and covers the worker reply. WAIT and WAIT_ANY durations, idle sessions, and handler execution do not consume that budget. SQLite `busy_timeout` remains 5,000 milliseconds and is independent of this deadline and the client's communication timeout.

Expiry stops admissions, closes client sessions, and exits nonzero. Fatal storage failure starts driver close immediately, including during an ongoing graceful drain. Closing the driver prevents queued callers from executing new work on the failed connection. A timed-out write may have committed; expiry neither proves rollback nor triggers replay. Earlier confirmed commits remain subject to the selected durability mode.

Connection cancellation can prevent storage work before it begins. It does not revoke dispatched SQL. Missing confirmation remains an unknown outcome, even if shutdown later terminates the driver child. The package never replays an operation automatically.

Normal shutdown drains already-dispatched work before best-effort storage maintenance and close. Closing client sockets does not cancel that SQL or guarantee confirmation. Shutdown shares one five-second budget across draining, maintenance and driver close, starting at the first stop request. Fatal failure or exhaustion of that budget starts close immediately without granting another budget. Expiry during maintenance reports a maintenance deadline without changing the successful drain's exit status. Storage forwards cancellation from every close caller to the same driver close, whose own five-second ceiling still applies. A later caller can tighten an existing close to the original broker budget, but cannot restart close or extend its budget. Every caller awaits actual cleanup, even after cancellation. The broker waits for that cleanup before removing its socket or releasing locks.

Use an external supervisor for a hard process-exit deadline. Configure it to clean up the entire process group after an abrupt broker exit.

**Known upstream limit:** in the locked `amphp/parallel` 2.4.0, `vendor/amphp/parallel/src/Context/ProcessContext.php:284–288`, `join($cancellation)` passes cancellation to `receiveExitResult()` but not to the subsequent `$this->process->join()`. Thus the final process-exit wait is not independently cancellable through that API. Updating `amphp/process` fixes the lost-notification defect above; it does not fix this separate cancellation gap. This package does not patch or bypass that upstream join, and its shutdown budgets are not a substitute for an external hard process-exit deadline.

## Shutdown disk reclamation

After a healthy client drain, while still holding its lifetime locks, the broker submits a shutdown-only no-op through the serial executor. This waits behind any already-dispatched notifier lookup before releasing executor ownership; it uses the remaining shutdown budget, not a new deadline. It then uses the same driver's SQLite connection for `PRAGMA wal_checkpoint(TRUNCATE)`. If the free list contains **at least 1 MiB and at least 25% of all database pages**, it runs `VACUUM`, then checkpoints with `TRUNCATE` again because vacuuming writes to the WAL. Smaller free lists are retained for reuse. There is no maintenance work per message, no change to synchronous mode or the 1,000-page automatic checkpoint, and no `journal_size_limit` (which would not impose a hard running WAL-size cap).

After `completed` maintenance, the WAL is absent or zero-length and the free list is zero. After `skipped_below_threshold`, checkpointing still completed: the WAL is absent or zero-length and free bytes are less than `max(1 MiB, database bytes / 4)`. These bounds concern allocated SQLite pages, including schema, indexes and partially filled pages, not just payload bytes. `busy`, `failed`, `deadline_reached` and `not_attempted` promise no file-size bound. Maintenance failures do not change a successful drain's exit status; data remains subject to the unchanged durability guarantees below.

Existing databases, including `auto_vacuum=NONE`, need no migration. Conditional `VACUUM` avoids introducing auto-vacuum pointer-map work on mutations. It preserves queued rows, IDs, payloads, headers, delays and reservation fields. It rewrites the database and can require free disk space of up to about twice the original database size. Insufficient space produces a reported maintenance failure; SQLite leaves the data intact. Large queues may exceed the remaining shutdown budget. No size-based time prediction is made: an already-expired budget skips maintenance, otherwise it uses only the remaining budget. Interrupted vacuuming is recovered atomically by SQLite. Abrupt termination skips maintenance; the next successful clean shutdown can reclaim the space.

Lifetime locks exclude other cooperating brokers; the driver's child is the process that actually opens SQLite. Clients use the broker socket, not the database. **Do not access the database directly while a broker owns it.** Arbitrary SQLite tools and direct storage users do not honor these advisory locks. A checkpoint reporting busy is reported as incomplete maintenance, not success; SQLite's own locking continues to protect data.

The foreground command emits JSON lifecycle events: `ready` once before serving, `maintenance` after shutdown work, then `stopped` with the exit code. Exceptions instead emit `failed` on stderr. The maintenance event has an `outcome` (`completed`, `skipped_below_threshold`, `busy`, `failed`, `deadline_reached`, or `not_attempted`) and an `error` containing the actual exception message when present. Busy, failed and deadline diagnostics go to stderr; other maintenance outcomes go to stdout. Consumers must select events by `event`, not assume every line after readiness is `stopped`. Embedded callers can inspect `Broker::maintenanceResult()` after `run()`; the readiness callback is unchanged. Fatal/startup-failure paths do not perform maintenance.

## Durability

| Mode | Meaning |
| --- | --- |
| NORMAL | Default. Preserves commits across application or process crashes. Recent commits can be lost after an OS crash or power failure. |
| FULL | Stronger commit durability across OS crashes and power loss when storage honors synchronization. |

Use `--synchronous=normal|full`, bundle `sqlite_queue.synchronous`, or `Sqlite\SqliteSynchronousMode`. NORMAL is not power-loss durability. Prefer FULL or a durable upstream outbox when a confirmed send must survive machine failure.

## Embedding

Applications use the same broker command, clients, DSNs, and frames. Existing databases need no schema migration. Receive selects the ID and payload, conditionally reserves the row, and commits in one immediate transaction. It does not use data-changing `RETURNING`.
