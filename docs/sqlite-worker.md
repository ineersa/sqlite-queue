# SQLite storage architecture

The broker uses one asynchronous connection from the `ineersa/amp-sqlite3` fork, installed as `fabpot/amphp-sqlite3`. The driver owns SQLite execution in a child process and the IPC that carries its requests. The package owns the queue's SQL and policy.

## Process model

| Component | Responsibility |
| --- | --- |
| `BrokerFactory` | Acquires lifetime locks, prepares the database, initializes storage, and binds the socket before handing over a ready broker. Failed startup cleans up acquired resources. Accepts an optional `Fabpot\Amp\Sqlite\SqliteConnector`; the default keeps the driver's process isolation. |
| `Broker` | Owns client sessions, admissions, storage deadlines, and shutdown. |
| `QueueNotifier` | Coordinates WAIT/WAIT_ANY and rechecks watched queues against persisted eligibility. |
| `Queue` | Validates message policy, creates the epoch and delivery tokens, and interprets receipts. |
| `SqliteQueueStorage` | Owns one driver connection and exclusive operation executor; initializes the schema and validates operation results. `open()` accepts an optional connector for the same reason. |
| `QueueWorkerOperation` | Runs queue SQL and samples mutation time inside worker-owned transactions. |
| Driver | Executes SQLite calls, serializes complete operations, carries results over IPC, and closes or terminates its child. |

Each driver request performs a complete insert, claim, settlement, renewal, or eligibility lookup. Mutations use immediate transactions; eligibility is read-only. Worker operations return explicit commit, rollback, or read-only outcomes, which storage checks before returning data. The executor exclusively owns the connection and runs operations serially. There is no package operation pipeline or connection pool.

Waiting for driver ownership or a result suspends a fiber rather than running blocking SQLite calls on the broker's event loop. Sockets, notifier timers, and signal callbacks can continue while SQLite executes. Transactions do not contain handlers, client socket I/O, or waits for future messages.

Mutation clocks are sampled in the worker after transaction acquisition. The optional `BrokerFactory` clock controls notifier scheduling, not mutation timestamps. Restart leaves persisted deadlines unchanged and creates a fresh Queue epoch.

Readiness reports `storage_execution: "fabpot"` and the effective synchronous mode. The broker does not independently monitor idle child exits or replace failed connections; an observed driver failure during storage work stops service. Readiness does not expose a driver-child PID.

## Connection configuration

The package requires `amphp/process ^2.1.2`, including for downstream installs. Version 2.1.0 could close a process-exit pipe while retaining its disabled event-loop watcher. After descriptor reuse, destroying the old handle could suppress a newer process's readiness notifications under libuv, leaving `join()` waiting even though the child had exited. This affects long-lived embedded applications, not just tests. Upstream fixed the watcher lifetime in [amphp/process #85](https://github.com/amphp/process/pull/85); the minimum includes the follow-up wrapper-process fixes through 2.1.2.

| Setting | Standard storage configuration |
| --- | --- |
| Database | File-backed; in-memory storage is rejected. |
| SQLite version | At least 3.31.0, checked during initialization. |
| Journal mode | WAL, verified by readback. |
| Synchronous mode | NORMAL by default, or FULL; verified against the requested mode. |
| Page size | 1,024 bytes for newly created databases; eligible existing 4,096-byte queue databases convert automatically once at broker startup. |
| Secure delete | FAST by default, or ON; verified against the requested mode. `FAST` zeroes deleted B-tree cells on dirty pages without extra WAL writes for freed overflow pages, which can leave readable deleted payloads on free pages even after checkpoint (including existing databases) until overwritten or vacuumed. `ON` zeroes freed overflow pages immediately at higher write volume. |
| SQLite busy timeout | 5,000 milliseconds. |
| WAL autocheckpoint | ~4 MiB (`4,000` pages at 1,024-byte pages; scaled to `max(1, intdiv(4_096_000, page_size))` for databases with another page size, keeping `1,000` pages on 4,096-byte databases). |
| Write transaction mode | Immediate. |

The public broker configuration selects synchronous mode with `--synchronous=normal|full` or bundle `sqlite_queue.synchronous` (PHP `SqliteSynchronousMode`), and `secure_delete` mode with `--secure-delete=fast|on` or bundle `sqlite_queue.secure_delete` (quote `'on'` in YAML; PHP `SqliteSecureDeleteMode`).

The advanced [engine API](queue-engine.md#opening-and-ownership) can take exclusive ownership of an already configured driver connection. It does not grant concurrent access to that connection or make independent database access safe while a broker owns the file.

### Startup page-size conversion

When the broker opens an existing database under its lifetime locks and within the existing startup storage budget (`BrokerFactory::storageOperationTimeoutSeconds`, 10 seconds by default), it checks whether the file is an eligible legacy 4,096-byte queue database: `PRAGMA page_size` is `4096`, `queue_messages` is the only non-internal table in `sqlite_master`, and its columns match the queue schema. Already-converted 1,024-byte databases, new databases, custom page sizes, and databases containing unrelated tables are never rewritten or switched out of WAL mode. Direct `SqliteQueueStorage::open()` and `fromConnection()` callers do not perform automatic conversion.

For an eligible 4,096-byte queue database, the broker runs a one-time conversion on its driver worker connection before reporting `ready`:

1. `PRAGMA wal_checkpoint(TRUNCATE)` (checking that no reader holds the WAL busy).
2. `PRAGMA journal_mode = DELETE`, preserving the configured `synchronous` mode during rollback journaling.
3. `PRAGMA page_size = 1024` followed by `VACUUM` outside any transaction (preserving pending and reserved rows, binary payloads, delays, and `sqlite_sequence`).
4. `PRAGMA journal_mode = WAL`, then verification of `WAL`, `synchronous`, `secure_delete`, `page_size = 1024`, `wal_autocheckpoint = 4000`, and `PRAGMA integrity_check = ok`.

Subsequent broker starts see `page_size = 1024` and skip conversion with no migration ledger. Conversion uses `VACUUM` and can temporarily require free disk space of up to about twice the database size; take an [offline backup](operations.md#back-up-offline) before upgrading large legacy databases. On a recoverable conversion error within the startup budget (such as a busy external WAL reader or failed `VACUUM` that restores cleanly to verified 4,096-byte WAL mode with `integrity_check = ok` and `wal_autocheckpoint = 1000`), the broker emits a warning on stderr (also readable via `Broker::startupWarning()`), starts in 4,096-byte WAL mode, and retries automatically on the next broker start. On cancellation, startup budget expiry, connection loss, or uncertain verification state, startup fails closed without binding the socket or reporting `ready`; interrupted rollback-journal `VACUUM` is recovered atomically by SQLite on the next start.

## Cancellation and budgets

These bounds have different owners. Neither a long handler nor a long reservation requires increasing every timeout.

| Bound | Default or limit | What it covers |
| --- | --- | --- |
| Client connect and exchange allowance | 10 seconds | Connection establishment and each exchange. WAIT/WAIT_ANY add the requested wait duration to the exchange allowance. Configurable through `Client::connect()`'s positive, finite `timeout`; there is no 30-second client-setting cap. |
| Broker handshake read | 5 seconds | The initial HELLO frame. |
| Established-session idle time | Unbounded | Waiting for the first bytes of the next request does not expire the owning connection. |
| Established partial-frame read | 30 seconds | Starts after the first one through four outer-prefix bytes arrive; covers the remaining prefix, control, and payload. |
| Broker response write | 5 seconds | A normal or best-effort error frame write. |
| Public WAIT/WAIT_ANY | 0 through 30,000 milliseconds | Readiness waiting, not reservation or handler execution. |
| Native Messenger idle wait | Up to 1,000 milliseconds | Each adapter idle wait or bounded fallback. |
| SQLite busy timeout | 5,000 milliseconds | SQLite lock contention, not a whole-operation deadline. |
| Broker storage startup | 10 seconds overall | One deadline for connection acquisition, configuration readback, and schema initialization. |
| Broker storage operation | 10 seconds per operation | SEND, RECEIVE, ACK, REJECT, KEEPALIVE, and notifier eligibility lookups, including serial ownership waiting and worker reply. |
| Broker shutdown | 5 seconds shared | Starts at the first stop request; covers graceful draining, best-effort maintenance, and driver close. |
| Driver close ceiling | 5 seconds | Driver cleanup, additionally constrained by the supplied cancellation. It does not renew the broker's budget. |

`BrokerFactory::storageOperationTimeoutSeconds` configures both the startup storage deadline and individual storage-operation deadlines. It must be positive and finite. There is no corresponding broker CLI option. Lock acquisition and socket binding are outside the startup **storage** timer.

WAIT/WAIT_ANY durations, established-session idle time, and handler execution are excluded from storage-operation deadlines. Eligibility queries made for a wait are included. Each lookup has its own storage deadline; the wait as a whole is not a ten-second storage call. Direct `Queue` and `SqliteQueueStorage` use do not install the broker's overall deadlines.

### Shutdown and escalation

Normal stop closes admissions and client sockets, then lets already-dispatched storage work drain within the original shared budget. Closing a socket does not itself cancel dispatched SQL. After a healthy drain, best-effort disk maintenance uses only the remaining budget. Storage then closes before endpoint removal and lifetime-lock release. Maintenance failure or deadline expiry is reported separately and does not change the successful drain's exit status.

A storage failure or operation-deadline expiry is fatal: it starts storage close immediately, even during an existing graceful drain. Exhausting the shared shutdown budget also forces that escalation. The driver prevents queued callers from starting new work on the failed connection and terminates an unresponsive child. No separate error-frame write delays fatal storage shutdown.

Storage distinguishes close-started from close-completed. All close callers await one completion result. Cancellation from a later caller reaches the existing driver close and can tighten its budget, including a close already started while validating an invalid application reply. It cannot restart close, extend the deadline, or abandon cleanup. The broker retains its endpoint and lifetime locks until actual storage cleanup completes.

Driver close can force termination after a close-protocol failure without reporting that failure to the broker. Exit zero therefore does not certify that every driver shutdown was graceful. Use an external supervisor for a hard process-exit deadline and cleanup of the process group after an abrupt broker exit.

For cancellation, mutation uncertainty, and explicit recovery, use the shared [uncertain-operation contract](contracts.md#uncertain-operations-and-cancellation).

**Known upstream limit:** in the locked `amphp/parallel` 2.4.0, `vendor/amphp/parallel/src/Context/ProcessContext.php:284–288`, `join($cancellation)` passes cancellation to `receiveExitResult()` but not to the subsequent `$this->process->join()`. The final process-exit wait is therefore not independently cancellable through that API. Updating `amphp/process` fixes the lost-notification defect above, not this separate cancellation gap. This package does not patch or bypass that join; shutdown budgets do not replace an external hard process-exit deadline.

## Shutdown disk reclamation

After a healthy client drain, while still holding its lifetime locks, the broker submits a shutdown-only no-op through the serial executor. This waits behind any already-dispatched notifier lookup before releasing executor ownership; it uses the remaining shutdown budget, not a new deadline. It then uses the same driver's SQLite connection for `PRAGMA wal_checkpoint(TRUNCATE)`. If the free list contains **at least 1 MiB and at least 25% of all database pages**, it runs `VACUUM`, then checkpoints with `TRUNCATE` again because vacuuming writes to the WAL. Smaller free lists are retained for reuse. There is no maintenance work per message, no change to synchronous mode or the ~4 MiB automatic checkpoint threshold, and no `journal_size_limit` (which would not impose a hard running WAL-size cap).

After `completed` maintenance, the WAL is absent or zero-length and the free list is zero. After `skipped_below_threshold`, checkpointing still completed: the WAL is absent or zero-length and free bytes are less than `max(1 MiB, database bytes / 4)`. These bounds concern allocated SQLite pages, including schema, indexes and partially filled pages, not just payload bytes. `busy`, `failed`, `deadline_reached` and `not_attempted` promise no file-size bound. Maintenance failures do not change a successful drain's exit status; data remains subject to the unchanged durability guarantees below.

Existing databases, including `auto_vacuum=NONE`, need no migration. Conditional `VACUUM` avoids introducing auto-vacuum pointer-map work on mutations. It preserves queued rows, IDs, payloads, headers, delays and reservation fields. It rewrites the database and can require free disk space of up to about twice the original database size. Insufficient space produces a reported maintenance failure; SQLite leaves the data intact. Large queues may exceed the remaining shutdown budget. No size-based time prediction is made: an already-expired budget skips maintenance, otherwise it uses only the remaining budget. Interrupted vacuuming is recovered atomically by SQLite. Abrupt termination skips maintenance; the next successful clean shutdown can reclaim the space.

Lifetime locks exclude other cooperating brokers; the driver's child is the process that actually opens SQLite. Clients use the broker socket, not the database. **Do not access the database directly while a broker owns it.** Arbitrary SQLite tools and direct storage users do not honor these advisory locks. A checkpoint reporting busy is reported as incomplete maintenance, not success; SQLite's own locking continues to protect data.

The foreground command emits JSON lifecycle events: `ready` once before serving, `maintenance` after shutdown work, then `stopped` with the exit code. Exceptions instead emit `failed` on stderr. The maintenance event has an `outcome` (`completed`, `skipped_below_threshold`, `busy`, `failed`, `deadline_reached`, or `not_attempted`) and an `error` containing the actual exception message when present. Busy, failed and deadline diagnostics go to stderr; other maintenance outcomes go to stdout. Consumers must select events by `event`, not assume every line after readiness is `stopped`. Embedded callers can inspect `Broker::maintenanceResult()` after `run()`; the readiness callback is unchanged. Fatal/startup-failure paths do not perform maintenance.

## Durability

The configured synchronous mode applies to writes for every queue on the connection. See [storage and durability](contracts.md#storage-and-durability) for NORMAL and FULL guarantees across process crashes and power loss, and for their limits on delivery guarantees.
