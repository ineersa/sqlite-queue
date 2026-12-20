<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Sqlite;

use Amp\Cancellation;
use Amp\CancelledException;
use Amp\DeferredCancellation;
use Amp\DeferredFuture;
use Fabpot\Amp\Sqlite\SqliteConfig;
use Fabpot\Amp\Sqlite\SqliteConnector;
use Fabpot\Amp\Sqlite\SqliteJournalMode;
use Fabpot\Amp\Sqlite\SqliteLink;
use Fabpot\Amp\Sqlite\SqliteSynchronousMode as DriverSynchronousMode;
use Fabpot\Amp\Sqlite\SqliteTransactionMode;
use Fabpot\Amp\Sqlite\SqliteWorkerOperationConnection;
use Fabpot\Amp\Sqlite\Worker\DTO\OperationResultDTO;
use Fabpot\Amp\Sqlite\Worker\Mode;
use Fabpot\Amp\Sqlite\Worker\Operation;
use Fabpot\Amp\Sqlite\Worker\OperationExecutor;
use Fabpot\Amp\Sqlite\Worker\Outcome;
use Ineersa\SqliteQueue\Protocol\ProtocolLimits;
use Ineersa\SqliteQueue\Sqlite\DTO\MaintenanceResultDTO;

use function Amp\async;

/** Complete queue operations over the driver's exclusively owned serial executor. */
final class SqliteQueueStorage
{
    private const int BUSY_TIMEOUT_MILLISECONDS = 5_000;
    private const int PAGE_SIZE_BYTES = 1_024;
    private const int LEGACY_PAGE_SIZE_BYTES = 4_096;
    private const string SECURE_DELETE_MODE = 'FAST';
    private const int WAL_AUTOCHECKPOINT_PAGES = 4_000;
    private const int MINIMUM_RECLAIMABLE_BYTES = 1_048_576;
    /** Vacuum only when at least one quarter of the database is free. */
    private const int FREE_PAGE_RATIO_DENOMINATOR = 4;
    private const string SQLITE_MINIMUM_VERSION = '3.31.0';
    private const array NON_MUTATING_FOREIGN_KEY_ACTIONS = ['NO ACTION', 'RESTRICT'];
    private bool $closeStarted = false;
    /** @var DeferredFuture<void> Completion of the first close, including driver cleanup. */
    private readonly DeferredFuture $closeCompletion;
    /** Every close caller may tighten the one driver close's budget. */
    private readonly DeferredCancellation $closeCancellation;

    /** @param array{journal_mode: string, synchronous: string, busy_timeout: int, wal_autocheckpoint: int, sqlite_version: string} $configuration */
    private function __construct(
        private readonly SqliteWorkerOperationConnection $connection,
        private readonly OperationExecutor $executor,
        private readonly array $configuration,
        private readonly ProtocolLimits $limits,
    ) {
        $this->closeCompletion = new DeferredFuture();
        $this->closeCompletion->getFuture()->ignore();
        $this->closeCancellation = new DeferredCancellation();
    }

    /**
     * Cancellation covers acquisition, configuration readback and schema setup.
     * The operation class injects its worker clock.
     *
     * @param class-string<Operation> $workerOperation
     */
    public static function open(
        string $path,
        SqliteSynchronousMode $synchronous = SqliteSynchronousMode::Normal,
        ?Cancellation $cancellation = null,
        string $workerOperation = QueueWorkerOperation::class,
        ?ProtocolLimits $limits = null,
        // Ordinary callers keep the driver's default ProcessContextFactory isolation without constructing the connector.
        SqliteConnector $connector = new SqliteConnector(),
        bool $brokerStartup = false,
    ): self {
        if ('' === $path || ':memory:' === $path) {
            throw new \InvalidArgumentException('Queue storage requires a database file path.');
        }
        $limits ??= ProtocolLimits::defaults();
        $config = (new SqliteConfig($path))
            ->withJournalMode(SqliteJournalMode::Wal)
            ->withSynchronousMode(match ($synchronous) {
                SqliteSynchronousMode::Normal => DriverSynchronousMode::Normal,
                SqliteSynchronousMode::Full => DriverSynchronousMode::Full,
            })
            ->withTransactionMode(SqliteTransactionMode::Immediate)
            ->withBusyTimeout(self::BUSY_TIMEOUT_MILLISECONDS)
            ->withPragma('page_size', self::PAGE_SIZE_BYTES)
            ->withPragma('secure_delete', self::SECURE_DELETE_MODE)
            ->withPragma('wal_autocheckpoint', self::WAL_AUTOCHECKPOINT_PAGES)
            ->withWorkerOperations([QueueWorkerProtocol::OPERATION_NAME => $workerOperation]);

        return self::fromConnection($connector->connect($config, $cancellation), $synchronous, $cancellation, $limits, $brokerStartup);
    }

    /** Transfers an acquired connection. Optional cancellation also bounds readback/schema initialization. */
    public static function fromConnection(SqliteWorkerOperationConnection $connection, SqliteSynchronousMode $synchronous, ?Cancellation $cancellation = null, ?ProtocolLimits $limits = null, bool $brokerStartup = false): self
    {
        $limits ??= ProtocolLimits::defaults();
        $initialization = async(static function () use ($connection, $synchronous, $limits, $brokerStartup): self {
            $configuration = [
                'journal_mode' => (string) self::scalar($connection, 'PRAGMA journal_mode'),
                'synchronous' => match (self::scalar($connection, 'PRAGMA synchronous')) {
                    1 => SqliteSynchronousMode::Normal->value,
                    2 => SqliteSynchronousMode::Full->value,
                    default => throw new \RuntimeException('Effective synchronous mode must be normal or full.'),
                },
                'busy_timeout' => (int) self::scalar($connection, 'PRAGMA busy_timeout'),
                'wal_autocheckpoint' => (int) self::scalar($connection, 'PRAGMA wal_autocheckpoint'),
                'sqlite_version' => (string) self::scalar($connection, 'SELECT sqlite_version()'),
            ];
            if ($configuration['synchronous'] !== $synchronous->value) {
                throw new \RuntimeException('Effective synchronous mode does not match the configured mode.');
            }
            if (version_compare($configuration['sqlite_version'], self::SQLITE_MINIMUM_VERSION, '<')) {
                throw new \RuntimeException('SQLite '.self::SQLITE_MINIMUM_VERSION.' or newer is required.');
            }
            if ('wal' !== $configuration['journal_mode']) {
                throw new \RuntimeException('Queue storage requires effective file-backed WAL mode.');
            }
            // Exact sqlite_master text of every object SCHEMA_SQL creates, keyed by type and name.
            $current = [];
            foreach (explode(';', QueueSql::SCHEMA_SQL) as $statement) {
                if (1 === preg_match('/^CREATE (TABLE|INDEX) IF NOT EXISTS (\w+) /', trim($statement), $match)) {
                    $current[strtolower($match[1]).' '.$match[2]] = str_replace(' IF NOT EXISTS', '', trim($statement));
                }
            }
            ksort($current);
            $name = static fn (string $object): string => explode(' ', $object, 2)[1];
            $names = array_map($name, array_keys($current));
            // Released single-table layout; databases created before queue_messages_ready existed lack that index.
            $legacyLayout = ['index queue_messages_order' => $current['index queue_messages_order'], 'index queue_messages_ready' => $current['index queue_messages_ready'], 'table queue_messages' => QueueSql::LEGACY_TABLE_SQL];
            $legacyWithoutReady = array_diff_key($legacyLayout, ['index queue_messages_ready' => true]);
            // With open()'s IMMEDIATE mode the schema decision runs under SQLite's write lock, so concurrent openers upgrade a legacy table once.
            // A deferred fromConnection() connection that loses the race fails with SQLITE_BUSY instead; nothing is changed twice.
            $schema = $connection->beginTransaction();
            try {
                // SQLite resolves identifiers ASCII case-insensitively, but connections may override NOCASE and SQL functions, so names are compared in PHP.
                $isQueueName = static fn (mixed $identifier): bool => \in_array(strtolower((string) $identifier), $names, true);
                $objects = [];
                $shadowed = false;
                $triggered = false;
                $result = $schema->query("SELECT 'main' AS origin, type, name, tbl_name, sql FROM main.sqlite_master UNION ALL SELECT 'temp', type, name, tbl_name, sql FROM temp.sqlite_master");
                try {
                    while (null !== $row = $result->fetchRow()) {
                        if ('temp' === $row['origin']) {
                            $shadowed = $shadowed || $isQueueName($row['name']) || $isQueueName($row['tbl_name']);
                            continue;
                        }
                        $triggered = $triggered || ('trigger' === $row['type'] && $isQueueName($row['tbl_name']));
                        if (!str_starts_with(strtolower((string) $row['name']), 'sqlite_')) {
                            $objects[$row['type'].' '.$row['name']] = $row['sql'];
                        }
                    }
                } finally {
                    $result->close();
                }
                // Unqualified queue SQL resolves temp objects first, so a shadowing temp object would divert durable rows into temp storage.
                if ($shadowed) {
                    throw new \RuntimeException('Connection has temporary schema objects that shadow queue storage.');
                }
                ksort($objects);
                $legacy = QueueSql::LEGACY_TABLE_SQL === ($objects['table queue_messages'] ?? null);
                if ($legacy && $objects !== $legacyLayout && $objects !== $legacyWithoutReady) {
                    // Migration drops and recreates queue_messages, so it refuses anything it could not preserve exactly.
                    throw new \RuntimeException('Legacy queue database contains unexpected schema objects.');
                }
                $complete = array_intersect_key($objects, $current) === $current;
                $absent = [] === array_intersect($names, array_map(strtolower(...), array_map($name, array_keys($objects))));
                if (!$legacy && !$complete && !$absent) {
                    throw new \RuntimeException('Existing queue schema is incomplete or unsupported.');
                }
                // Row counts exclude trigger effects, so a trigger could change or delete a stored payload behind a confirmed send.
                if ($triggered) {
                    throw new \RuntimeException('Queue tables have unsupported triggers.');
                }
                // Mutating actions change child rows on queue writes and fire child triggers, which row counts exclude too.
                // Checked even when this connection does not enforce foreign keys. The message id is never updated, so its ON UPDATE action cannot run.
                foreach (array_keys($objects) as $object) {
                    if (!str_starts_with($object, 'table ')) {
                        continue;
                    }
                    $result = $schema->query('PRAGMA main.foreign_key_list("'.str_replace('"', '""', $name($object)).'")');
                    try {
                        while (null !== $row = $result->fetchRow()) {
                            $mutatesOnDelete = !\in_array($row['on_delete'], self::NON_MUTATING_FOREIGN_KEY_ACTIONS, true);
                            $mutatesOnUpdate = !\in_array($row['on_update'], self::NON_MUTATING_FOREIGN_KEY_ACTIONS, true) && 'id' !== strtolower((string) ($row['to'] ?? 'id'));
                            if ($isQueueName($row['table']) && ($mutatesOnDelete || $mutatesOnUpdate)) {
                                throw new \RuntimeException('Foreign keys with mutating actions reference queue tables.');
                            }
                        }
                    } finally {
                        $result->close();
                    }
                }
                if (!$complete) {
                    foreach (explode(';', $legacy ? QueueSql::LEGACY_SPLIT_SQL : QueueSql::SCHEMA_SQL) as $statement) {
                        if ('' !== trim($statement)) {
                            $schema->query($statement)->close();
                        }
                    }
                }
                $schema->commit();
            } catch (\Throwable $error) {
                try {
                    if ($schema->isActive()) {
                        $schema->rollback();
                    }
                } finally {
                    // Rollback failure must not replace the schema diagnostic.
                    throw $error;
                }
            }
            if ($brokerStartup && self::LEGACY_PAGE_SIZE_BYTES === (int) self::scalar($connection, 'PRAGMA page_size') && 0 === (int) self::scalar($connection, 'PRAGMA user_version')) {
                // Rebuild only a database holding exactly the queue schema; one with foreign objects keeps its page size.
                $canonical = $legacy || $objects === $current;
                if ($canonical) {
                    $connection->query('PRAGMA synchronous = FULL')->close();
                    if (2 !== self::scalar($connection, 'PRAGMA synchronous')) {
                        throw new \RuntimeException('Legacy 4 KiB queue rebuild requires FULL synchronous mode.');
                    }
                    if ('ok' !== self::scalar($connection, 'PRAGMA integrity_check')) {
                        throw new \RuntimeException('Legacy 4 KiB queue failed pre-rebuild integrity check.');
                    }
                    if (0 !== self::scalar($connection, 'PRAGMA wal_checkpoint(TRUNCATE)')) {
                        throw new \RuntimeException('Legacy 4 KiB queue WAL checkpoint did not complete.');
                    }
                    if ('delete' !== strtolower((string) self::scalar($connection, 'PRAGMA journal_mode = DELETE'))) {
                        throw new \RuntimeException('Failed to switch database to rollback journal mode.');
                    }
                    $connection->query('PRAGMA page_size = '.self::PAGE_SIZE_BYTES)->close();
                    $connection->query('VACUUM')->close();
                    if ('wal' !== strtolower((string) self::scalar($connection, 'PRAGMA journal_mode = WAL'))) {
                        throw new \RuntimeException('Failed to restore WAL mode after page-size rebuild.');
                    }
                    if (self::PAGE_SIZE_BYTES !== (int) self::scalar($connection, 'PRAGMA page_size')) {
                        throw new \RuntimeException('Database page size is not 1,024 bytes after rebuild.');
                    }
                    $connection->query('PRAGMA synchronous = '.strtoupper($synchronous->value))->close();
                    if ((SqliteSynchronousMode::Normal === $synchronous ? 1 : 2) !== self::scalar($connection, 'PRAGMA synchronous')) {
                        throw new \RuntimeException('Failed to restore synchronous mode after page-size rebuild.');
                    }
                }
            }
            $executor = $connection->createWorkerOperationExecutor($limits->maximumResultBytes(), QueueWorkerProtocol::MAXIMUM_RESULT_ROWS);

            return new self($connection, $executor, $configuration, $limits);
        });
        $initialization->ignore();
        try {
            return $initialization->await($cancellation);
        } catch (\Throwable $error) {
            try {
                $connection->close($cancellation);
            } finally {
                // Cleanup must not replace the original initialization failure.
                throw $error;
            }
        }
    }

    public function protocolLimits(): ProtocolLimits
    {
        return $this->limits;
    }

    public function synchronousMode(): SqliteSynchronousMode
    {
        return SqliteSynchronousMode::from($this->configuration['synchronous']);
    }

    /** Startup snapshot, acquired before exclusive executor ownership.
     * @return array{journal_mode: string, synchronous: string, busy_timeout: int, wal_autocheckpoint: int, sqlite_version: string}
     */
    public function configuration(): array
    {
        return $this->configuration;
    }

    public function insert(string $queue, string $body, string $headers, int $delay): int
    {
        $result = $this->run(QueueStorageOperation::Insert, ['queue' => $queue, 'body' => $body, 'headers' => $headers, 'delay' => $delay]);
        $this->requireOutcome($result, Outcome::Commit, 'Worker insert reply');
        $data = $result->data;
        if (!\is_int($data['id'] ?? null)) {
            $this->invalidReply('Worker insert reply must contain an integer identity.');
        }

        return $data['id'];
    }

    /** @return ?array{id: int, body: string, headers: string, available_at: int, reserved_until: int} */
    public function claim(string $queue, string $ownerId, string $epoch, string $token, int $visibility): ?array
    {
        $result = $this->run(QueueStorageOperation::Claim, ['queue' => $queue, 'owner' => $ownerId, 'epoch' => $epoch, 'token' => $token, 'visibility' => $visibility]);
        $data = $result->data;
        if (!\array_key_exists('message', $data)) {
            $this->invalidReply('Worker claim reply is missing its message field.');
        }
        $message = $data['message'];
        if (null === $message) {
            $this->requireOutcome($result, Outcome::Rollback, 'Worker empty claim reply');

            return null;
        }
        $this->requireOutcome($result, Outcome::Commit, 'Worker populated claim reply');
        if (!\is_array($message)) {
            $this->invalidReply('Worker claim reply must contain a message or null.');
        }
        foreach (['id', 'available_at', 'reserved_until'] as $field) {
            if (!\is_int($message[$field] ?? null)) {
                $this->invalidReply('Worker claim '.$field.' must be an integer.');
            }
        }
        foreach (['body', 'headers'] as $field) {
            if (!\is_string($message[$field] ?? null)) {
                $this->invalidReply('Worker claim '.$field.' must contain bytes.');
            }
        }

        return ['id' => $message['id'], 'body' => $message['body'], 'headers' => $message['headers'], 'available_at' => $message['available_at'], 'reserved_until' => $message['reserved_until']];
    }

    public function settle(int $id, string $token, string $ownerId, string $epoch): SettlementResultEnum
    {
        $result = $this->run(QueueStorageOperation::Settle, ['id' => $id, 'token' => $token, 'owner' => $ownerId, 'epoch' => $epoch]);
        $this->requireOutcome($result, Outcome::Commit, 'Worker settlement reply');
        $data = $result->data;
        if (!\is_string($data['settlement'] ?? null)) {
            $this->invalidReply('Worker settlement reply must contain a status.');
        }
        $settlement = SettlementResultEnum::tryFrom($data['settlement']);
        if (null === $settlement) {
            $this->invalidReply('Worker settlement status is unknown.');
        }

        return $settlement;
    }

    public function keepalive(int $id, string $token, string $ownerId, string $epoch, int $visibility, int $minimum): int|SettlementResultEnum
    {
        $result = $this->run(QueueStorageOperation::Keepalive, ['id' => $id, 'token' => $token, 'owner' => $ownerId, 'epoch' => $epoch, 'visibility' => $visibility, 'minimum' => $minimum]);
        if (\array_key_exists('reserved_until', $result->data)) {
            $this->requireOutcome($result, Outcome::Commit, 'Worker keepalive reply');
            $deadline = $result->data['reserved_until'];
            if (['reserved_until'] !== array_keys($result->data) || !\is_int($deadline) || $deadline < 0) {
                $this->invalidReply('Worker keepalive reply must contain only a nonnegative integer expiry.');
            }

            return $deadline;
        }
        $this->requireOutcome($result, Outcome::Rollback, 'Worker rejected keepalive reply');
        if (['settlement'] !== array_keys($result->data) || !\is_string($result->data['settlement'])) {
            $this->invalidReply('Worker rejected keepalive reply must contain only a receipt failure.');
        }
        $failure = SettlementResultEnum::tryFrom($result->data['settlement']);
        if (null === $failure || SettlementResultEnum::Settled === $failure) {
            $this->invalidReply('Worker rejected keepalive receipt status is invalid.');
        }

        return $failure;
    }

    public function earliestEligibility(string $queue): ?int
    {
        $result = $this->run(QueueStorageOperation::Eligibility, ['queue' => $queue]);
        $this->requireOutcome($result, Outcome::ReadOnly, 'Worker eligibility reply');
        $data = $result->data;
        if (!\array_key_exists('ready_at', $data)) {
            $this->invalidReply('Worker eligibility reply is missing its ready_at field.');
        }
        $readyAt = $data['ready_at'];
        if (null !== $readyAt && !\is_int($readyAt)) {
            $this->invalidReply('Worker eligibility reply must contain an integer or null.');
        }

        return $readyAt;
    }

    /**
     * Best effort, only after the broker has drained users while holding its lifetime locks.
     * Releases executor ownership permanently; callers must close storage afterwards.
     */
    public function maintain(Cancellation $cancellation): MaintenanceResultDTO
    {
        try {
            $cancellation->throwIfRequested();
            $maintenance = async(function () use ($cancellation): MaintenanceResultDTO {
                // A cancelled WAIT can leave its notifier lookup dispatched. Queue a serial
                // barrier before releasing executor ownership, only on this shutdown path.
                $drained = $this->executor->run(QueueWorkerProtocol::OPERATION_NAME, ['operation' => QueueStorageOperation::Drain->value], Mode::ReadOnly);
                $this->requireOutcome($drained, Outcome::ReadOnly, 'Storage drain');
                $cancellation->throwIfRequested();
                $this->executor->close();
                if (0 !== self::scalar($this->connection, 'PRAGMA wal_checkpoint(TRUNCATE)')) {
                    return new MaintenanceResultDTO(MaintenanceOutcomeEnum::Busy, null);
                }
                $pageSize = (int) self::scalar($this->connection, 'PRAGMA page_size');
                $pages = (int) self::scalar($this->connection, 'PRAGMA page_count');
                $freePages = (int) self::scalar($this->connection, 'PRAGMA freelist_count');
                if ($freePages * $pageSize < self::MINIMUM_RECLAIMABLE_BYTES || $freePages * self::FREE_PAGE_RATIO_DENOMINATOR < $pages) {
                    return new MaintenanceResultDTO(MaintenanceOutcomeEnum::SkippedBelowThreshold, null);
                }
                $cancellation->throwIfRequested();
                $this->connection->query('VACUUM')->close();
                if (0 !== self::scalar($this->connection, 'PRAGMA wal_checkpoint(TRUNCATE)')) {
                    return new MaintenanceResultDTO(MaintenanceOutcomeEnum::Busy, null);
                }

                return new MaintenanceResultDTO(MaintenanceOutcomeEnum::Completed, null);
            });
            $maintenance->ignore();

            return $maintenance->await($cancellation);
        } catch (\Throwable $error) {
            $diagnostic = $error instanceof CancelledException ? ($error->getPrevious() ?? $error) : $error;

            return new MaintenanceResultDTO($cancellation->isRequested() ? MaintenanceOutcomeEnum::DeadlineReached : MaintenanceOutcomeEnum::Failed, $diagnostic->getMessage());
        }
    }

    /** Null adds no caller budget. Later cancellation tightens the existing close; all callers await cleanup. */
    public function close(?Cancellation $cancellation = null): void
    {
        $subscription = $cancellation?->subscribe($this->closeCancellation->cancel(...));
        try {
            if ($this->closeStarted) {
                // Cancellation reaches the driver, never abandons this completion await.
                $this->closeCompletion->getFuture()->await();

                return;
            }
            $this->closeStarted = true;
            try {
                $this->executor->close();
                $this->connection->close($this->closeCancellation->getCancellation());
                $this->closeCompletion->complete();
            } catch (\Throwable $error) {
                $this->closeCompletion->error($error);
                throw $error;
            }
        } finally {
            if (null !== $subscription) {
                $cancellation?->unsubscribe($subscription);
            }
        }
    }

    private function invalidReply(string $message): never
    {
        try {
            $this->close();
        } finally {
            // Cleanup must not replace the application-reply diagnostic.
            throw new \RuntimeException($message.' Outcome may be unknown; storage is closed.');
        }
    }

    private function requireOutcome(OperationResultDTO $result, Outcome $expected, string $description): void
    {
        if ($result->outcome !== $expected) {
            $this->invalidReply($description.' must have '.$expected->value.' outcome.');
        }
    }

    /** @param array<string, mixed> $parameters */
    private function run(QueueStorageOperation $operation, array $parameters): OperationResultDTO
    {
        if ($this->closeStarted) {
            throw new \RuntimeException('Queue storage is closed.');
        }

        if (QueueStorageOperation::Insert === $operation || QueueStorageOperation::Claim === $operation) {
            $parameters[QueueWorkerProtocol::MAX_PAYLOAD_PARAMETER] = $this->limits->maxPayload;
        }
        $result = $this->executor->run(QueueWorkerProtocol::OPERATION_NAME, ['operation' => $operation->value, ...$parameters], QueueStorageOperation::Eligibility === $operation ? Mode::ReadOnly : Mode::Transaction);
        if (\array_key_exists('validation_error', $result->data)) {
            $this->requireOutcome($result, Outcome::Rollback, 'Worker validation reply');
            if (QueueStorageOperation::Insert !== $operation && QueueStorageOperation::Keepalive !== $operation) {
                $this->invalidReply('Worker validation reply is only supported for insert or keepalive.');
            }
            if (['validation_error'] !== array_keys($result->data)) {
                $this->invalidReply('Worker validation reply must not contain success data.');
            }
            $code = $result->data['validation_error'];
            if (!\is_string($code)) {
                $this->invalidReply('Worker validation error code must be a string.');
            }
            $error = QueueValidationError::tryFrom($code);
            if (null === $error) {
                $this->invalidReply('Worker validation error code is unknown.');
            }
            if (QueueValidationError::NegativeKeepalive === $error && QueueStorageOperation::Keepalive !== $operation) {
                $this->invalidReply('Worker keepalive validation category requires a keepalive operation.');
            }
            if (QueueValidationError::NegativeDelay === $error && QueueStorageOperation::Insert !== $operation) {
                $this->invalidReply('Worker delay validation category requires an insert operation.');
            }

            throw new \InvalidArgumentException($error->message());
        }

        return $result;
    }

    /** SQLite reads mutable state; checkpoint pragmas also change it.
     * @phpstan-impure
     */
    private static function scalar(SqliteLink $connection, string $sql): mixed
    {
        $result = $connection->query($sql);
        try {
            $row = $result->fetchRow();
            if (null === $row) {
                throw new \RuntimeException('SQLite configuration query returned no row.');
            }

            return reset($row);
        } finally {
            $result->close();
        }
    }
}
