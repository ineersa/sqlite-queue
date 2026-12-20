# In-process queue engine

This is the advanced PHP API used by the broker. Most applications should use the [client](broker.md) or [Messenger transport](messenger.md) instead.

`Queue` owns message policy, receipt generation, and the Queue epoch. `SqliteQueueStorage` owns its driver connection, schema, SQL, and transaction boundary. Neither class owns a registry of live client sessions. See [storage architecture](sqlite-worker.md#process-model) for the worker execution model and [delivery contracts](contracts.md) for guarantees.

## Opening and ownership

The database directory must already exist. Open file-backed storage, construct the policy object, and close storage in `finally`:

```php
use Amp\DeferredCancellation;
use Ineersa\SqliteQueue\Queue;
use Ineersa\SqliteQueue\Sqlite\SqliteQueueStorage;
use Ineersa\SqliteQueue\ValueObject\QueueName;

$bodyBytes = 'example message';
$headerBytes = '';
$ownerId = bin2hex(random_bytes(32));
$lifetime = new DeferredCancellation();
$storage = SqliteQueueStorage::open('/absolute/path/queue.sqlite');

try {
	$queue = new Queue($storage);
	$name = new QueueName('emails');
	$id = $queue->send($name, $bodyBytes, $headerBytes, cancellation: $lifetime->getCancellation());
	$delivery = $queue->receive($name, $ownerId, $lifetime->getCancellation());
	if ($delivery !== null) {
		// Process $delivery->body outside the storage transaction.
		$queue->acknowledge($delivery->receipt, $ownerId, $lifetime->getCancellation());
	}
} finally {
	$lifetime->cancel();
	$storage->close();
}
```

`open()` accepts named `synchronous`, `cancellation`, and `connector` arguments. The default is `SqliteSynchronousMode::Normal`; pass `Ineersa\SqliteQueue\Sqlite\SqliteSynchronousMode::Full` for FULL. Omit `connector` to keep the driver's default `ProcessContextFactory` isolation, or pass a configured `Fabpot\Amp\Sqlite\SqliteConnector` when the host must control worker process launch. In-memory databases and an empty path are rejected. Initialization verifies SQLite 3.31.0 or newer, WAL, and the selected synchronous mode, then creates the tables and indexes if absent, upgrading a recognized pre-split single-table schema as described under [schema upgrade](#schema-upgrade). The standard connection uses a 1,024-byte page size for new databases (existing databases retain their page size), `PRAGMA secure_delete = FAST` (which may retain deleted data on freed overflow pages until overwritten or vacuumed), a 5,000-millisecond busy timeout, and a 4,000-page WAL autocheckpoint threshold (~4 MiB at 1,024-byte pages; ~16 MiB on existing 4,096-byte databases).

`SqliteQueueStorage::fromConnection(SqliteWorkerOperationConnection $connection, SqliteSynchronousMode $synchronous, ?Cancellation $cancellation = null): self` transfers exclusive ownership of an acquired driver connection. The connection must already have the required configuration and queue worker-operation registration. Initialization verifies configuration and creates or upgrades the schema; failure closes the transferred connection. Do not reuse that connection, change its configuration, or modify its schema concurrently.

`new Queue(SqliteQueueStorage $storage, int $visibilityTimeout = 60000)` requires positive visibility milliseconds. Queue does not acquire or close storage. Invalid visibility leaves caller-owned storage open. A Queue cannot be cloned; each new instance creates a fresh epoch.

**Direct engine use does not acquire the broker's lifetime locks, enforce its private-path checks, or install its startup and operation deadlines.** The caller owns those policies. An optional storage-initialization cancellation covers acquisition, readback, and schema setup as applicable; no overall initialization timeout is added by `open()` itself. Do not open the broker's database independently while the broker owns it.

A caller owns each client context: use a nonempty owner identity for receive, keepalive, ACK, and reject, and cancel its lifetime on disconnect. Reusing an owner string does not transfer a broker receipt to a new connection. A requested context cancellation raises `ClientContextClosedException`, with the Amp cancellation as its cause. The [uncertain-operation rules](contracts.md#uncertain-operations-and-cancellation) still apply after dispatch.

## API

The signatures below are methods on `Ineersa\SqliteQueue\Queue`. Types are `Amp\Cancellation`, `Ineersa\SqliteQueue\ValueObject\QueueName`, and `Ineersa\SqliteQueue\DTO\DeliveryDTO`.

| Method | Result |
| --- | --- |
| `send(QueueName $queue, string $body, string $headers = '', int $delay = 0, ?Cancellation $cancellation = null): int` | Committed positive insertion ID. Delay is nonnegative milliseconds, sampled after transaction acquisition. |
| `receive(QueueName $queue, string $ownerId, ?Cancellation $cancellation = null): ?DeliveryDTO` | A committed reservation, or `null` if no message can be claimed. Does not wait for future work. |
| `acknowledge(string $receipt, string $ownerId, ?Cancellation $cancellation = null): void` | Fenced terminal deletion. |
| `reject(string $receipt, string $ownerId, ?Cancellation $cancellation = null): void` | The same terminal deletion, without retry or rescheduling. |
| `keepalive(string $receipt, string $ownerId, int $minimumMilliseconds = 0, ?Cancellation $cancellation = null): int` | Committed expiry in Unix milliseconds. Zero uses configured visibility; a positive minimum cannot shorten the current lease. |
| `earliestEligibility(QueueName $queue, ?Cancellation $cancellation = null): ?int` | Earliest effective eligibility timestamp, or `null` for an empty queue. A scheduling hint, not a claim or wait. |

`DeliveryDTO` is readonly. Its fields are integer `id`, string `queue`, byte strings `body` and `headers`, string `receipt`, and integer Unix-millisecond timestamps `availableAt` and `reservedUntil`.

Construct `QueueName` at the boundary for untrusted strings. Names contain 1 through 255 ASCII letters, digits, dots, underscores, or hyphens and start with a letter or digit. Bodies and headers can be arbitrary bytes, including empty strings. The combined default maximum is 1,040,000 bytes; the active broker payload budget may raise or lower that bound. Validation rejects oversized payloads rather than truncating them. Delays and calculated deadlines must fit the PHP integer range.

Queue interprets receipt failures from storage and raises the [six concrete receipt exceptions](broker-protocol.md#receipt-errors). It retains no delivery history after deletion. There are no queue list, count, or purge methods.

### Closing storage

`SqliteQueueStorage::close(?Cancellation $cancellation = null): void` starts one close and rejects subsequent operations. Every caller awaits the same close completion and shares its result. The driver's own five-second close ceiling applies; supplied cancellation can tighten it. A later caller's cancellation also reaches the existing close, but cannot restart it, extend its budget, or abandon the cleanup await.

Configuration is available through `configuration(): array`, a startup snapshot containing `journal_mode`, `synchronous`, `busy_timeout`, `wal_autocheckpoint`, and `sqlite_version`, and through `synchronousMode(): SqliteSynchronousMode`. These do not query a live connection or grant concurrent access to it.

## Schema and ordering

`queue_messages` holds identity, queue, availability and reservation metadata for all queues. `queue_payloads` holds the immutable body and headers under the same `id`. SQLite also maintains `sqlite_sequence` for AUTOINCREMENT.

| Column | Meaning |
| --- | --- |
| `id INTEGER PRIMARY KEY AUTOINCREMENT` | Insertion sequence and identity. Committed IDs are not reused after ordinary deletion. |
| `queue TEXT NOT NULL` | Logical queue name. QueueName validation belongs to the API boundary. |
| `available_at INTEGER NOT NULL` | Send deadline; a CHECK requires a nonnegative value. |
| `reserved_until INTEGER` | Current visibility expiry, initially null. |
| `reservation_token TEXT` | Random 256-bit delivery token, initially null. |
| `owner_id TEXT` | Caller-supplied owner identity, initially null. |
| `broker_epoch TEXT` | Random 256-bit Queue identity, initially null. |

`queue_payloads` has `id INTEGER PRIMARY KEY` plus `body BLOB NOT NULL` and `headers BLOB NOT NULL`, opaque payloads whose CHECK constraints require BLOB storage types. Insert writes both rows and settlement deletes both rows in one worker transaction, so a payload never outlives its metadata. Each of those statements must affect exactly one row; otherwise, such as when a trigger silently ignores a row, the transaction rolls back and the operation fails. A metadata row without its payload fails the claim instead of being skipped.

A CHECK requires the four reservation fields to be either all null or all populated. The worker calculates nonnegative wall-clock milliseconds and rejects deadline overflow. Claim and renewal do not change `available_at`.

| Index | Purpose |
| --- | --- |
| `queue_messages_order(queue, id)` | Supports selection in insertion order within a queue. Future or reserved rows can increase scan work but do not block later eligible rows. |
| `queue_messages_ready(queue, max(available_at, coalesce(reserved_until, available_at)))` | Supports the earliest effective eligibility lookup for notifier scheduling. |

Receive selects the lowest eligible ID:

```sql
SELECT m.id, p.body, p.headers, m.available_at
FROM queue_messages m LEFT JOIN queue_payloads p ON p.id = m.id
WHERE m.queue = ? AND m.available_at <= ?
  AND (m.reserved_until IS NULL OR m.reserved_until <= ?)
ORDER BY m.id LIMIT 1
```

The complete claim runs inside one immediate transaction: acquire the write lock, sample time, select and validate the payload, conditionally reserve the row, then commit. Empty selection or a zero-row reservation update returns `null` after rollback. Driver materialization limits can reject oversized stored payloads before the reservation update; this is an error, not an empty-queue result. The operation does not use DML `RETURNING`.

Claim, renewal and redelivery update only the small `queue_messages` row. A growing row would make SQLite rewrite every overflow page of an inline payload, so keeping payloads in their own table keeps those writes independent of payload size. Committed WAL frames per operation, measured through the storage worker at 1,024-byte pages with an empty WAL before each operation:

| Body bytes | Layout | Insert | Reserve | Renew | Settle | Total |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 256 | single table | 4 | 2 | 2 | 3 | 11 |
| 256 | split | 5 | 2 | 2 | 4 | 13 |
| 1,024 | single table | 7 | 5 | 2 | 5 | 19 |
| 1,024 | split | 7 | 2 | 2 | 6 | 17 |
| 65,536 | single table | 70 | 68 | 2 | 5 | 145 |
| 65,536 | split | 70 | 2 | 2 | 6 | 80 |
| 2,378,311 | single table | 2,337 | 2,344 | 2 | 14 | 4,697 |
| 2,378,311 | split | 2,337 | 2 | 2 | 15 | 2,356 |

Messages small enough to share a page with their metadata (below roughly 900 bytes) pay one extra page on insert and on settlement. Larger messages no longer rewrite the payload when they are reserved.

Effective eligibility is `max(available_at, coalesce(reserved_until, available_at))`. `earliestEligibility()` returns the minimum for a queue, including a past timestamp when work is already ready. It does not hold a transaction while waiting for a future deadline. The [delivery contracts](contracts.md#eligibility-and-ordering) explain clock changes and the distinction between selection order and completion order.

### Schema upgrade

Databases created before the split hold body and headers in `queue_messages`. Every open recognizes that layout only when the table definition matches the released single-table schema exactly and the only other objects are its `queue_messages_order` and `queue_messages_ready` indexes, compared by type and exact definition. Databases created before `queue_messages_ready` existed may lack that index. One transaction then decides and upgrades. With the IMMEDIATE mode that `open()` configures, this happens under SQLite's write lock, so concurrent openers upgrade it once. A deferred connection passed to `fromConnection()` that loses the race fails to open with SQLITE_BUSY and changes nothing. The transaction copies payloads into `queue_payloads`, recreates `queue_messages` and its indexes, and restores the copied metadata. Pending, delayed and reserved rows keep their IDs, bytes, deadlines and reservation fields, and the AUTOINCREMENT high-water mark survives deletes of the newest rows. Any failure rolls back the whole upgrade and leaves the legacy layout intact; the next open retries it.

Before changing anything, initialization rejects a legacy layout with any extra or differently defined object, such as a view, a trigger sharing an index name, or a changed index. It also rejects a current layout in which either table or index is missing or differs from its exact definition, and any partial layout that holds only some queue objects. Persistent triggers on either queue table are rejected, because they could change or delete a stored payload without affecting the statement's row count. Foreign keys in other tables that reference either queue table with ON DELETE CASCADE, SET NULL or SET DEFAULT are rejected for the same reason: settlement would change child rows and fire their triggers. The same ON UPDATE actions are rejected unless they reference `id`, which is never updated. This applies whether or not the connection enforces foreign keys. NO ACTION and RESTRICT references remain allowed, but an enforced one makes settlement of a referenced message fail. A current layout may hold additional unrelated objects, including triggers on other tables and foreign keys between them. Queue names are matched without regard to ASCII case, as SQLite resolves them, even on a connection that overrides the NOCASE collation, so an object such as `Queue_Payloads` is a collision rather than an unrelated object. Because queue SQL names its tables without a schema prefix, initialization also rejects a connection with temporary objects named like queue tables or indexes, or temporary triggers on them, which would otherwise divert writes into temporary storage that disappears on close. These checks run once at open; sends do not rescan the schema, and the row-count checks remain the guard against rows ignored by triggers added later. The upgrade temporarily needs free disk space for a second copy of the payloads. Its time grows with stored payload volume and is bounded by the caller's startup cancellation; the broker uses its 10-second startup storage budget. A queue too large to upgrade within that budget rolls back on every broker start; upgrade it once with a direct `SqliteQueueStorage::open()` without cancellation while no broker runs. The old table's pages become free space: broker startup on a 4,096-byte database upgrades the schema first and then runs the page-size rebuild, which vacuums them. On 1,024-byte databases, [shutdown maintenance](sqlite-worker.md) reclaims them once its free-space thresholds are met. Earlier package versions cannot use an upgraded database; downgrading requires a backup taken before the upgrade.

## Visibility and receipts

The worker samples time after acquiring the write transaction. Claim writes a new token, owner, epoch, and expiry. Settlement and renewal match message ID and all reservation fields and require `reserved_until > now`.

A zero-row conditional mutation is diagnosed inside that transaction with the same clock sample. Missing or unreserved rows, owner mismatch, epoch mismatch, token mismatch, and expiry have distinct outcomes in that order. Matching all predicates without changing a row is an invariant error, not a receipt rejection. See [receipt errors](broker-protocol.md#receipt-errors) for wire codes and exception classes.

Reopening storage does not clear reservations. Constructing a new Queue changes the epoch, so old receipts cannot settle or renew those rows. At expiry, a new receive may claim them with a new token. [Reservation and keepalive contracts](contracts.md#reservations-and-receipts) define renewal, duplicate handling, and effect fencing.

## Failures and durability

Storage validates worker transaction outcomes and result shapes before confirming an operation. Contradictory or malformed application replies close storage. SQL and driver failures propagate; direct engine callers must handle them and own service shutdown. The broker adds its own fatal-failure and timeout policy, described under [cancellation and budgets](sqlite-worker.md#cancellation-and-budgets).

Successful mutation results follow commit. An exception is not proof that a mutation had no effect; use the shared [uncertain-operation rules](contracts.md#uncertain-operations-and-cancellation). NORMAL and FULL have different machine-failure guarantees, detailed under [storage and durability](contracts.md#storage-and-durability).
