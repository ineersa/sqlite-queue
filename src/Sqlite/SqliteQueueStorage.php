<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Sqlite;

use Amp\Cancellation;
use Amp\CancelledException;
use Amp\DeferredCancellation;
use Amp\DeferredFuture;
use Fabpot\Amp\Sqlite\SqliteConfig;
use Fabpot\Amp\Sqlite\SqliteConnectionException;
use Fabpot\Amp\Sqlite\SqliteConnector;
use Fabpot\Amp\Sqlite\SqliteJournalMode;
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
    private const int SECURE_DELETE_PRAGMA_ON = 1;
    private const int SECURE_DELETE_PRAGMA_FAST = 2;
    private const string SECURE_DELETE_PRAGMA_FAST_VALUE = 'FAST';
    /** Keeps the WAL autocheckpoint threshold at ~4 MiB across page sizes (4,000 pages at 1 KiB; 1,000 pages on legacy 4 KiB databases). */
    private const int WAL_AUTOCHECKPOINT_BYTES = 4_096_000;
    private const int MINIMUM_RECLAIMABLE_BYTES = 1_048_576;
    /** Vacuum only when at least one quarter of the database is free. */
    private const int FREE_PAGE_RATIO_DENOMINATOR = 4;
    private const string SQLITE_MINIMUM_VERSION = '3.31.0';
    /** @var list<string> Sorted column set required before rewriting a legacy 4,096-byte queue database. */
    private const array EXPECTED_QUEUE_COLUMNS = [
        'available_at',
        'body',
        'broker_epoch',
        'headers',
        'id',
        'owner_id',
        'queue',
        'reservation_token',
        'reserved_until',
    ];
    private bool $closeStarted = false;
    /** @var DeferredFuture<void> Completion of the first close, including driver cleanup. */
    private readonly DeferredFuture $closeCompletion;
    /** Every close caller may tighten the one driver close's budget. */
    private readonly DeferredCancellation $closeCancellation;

    /**
     * @param array{journal_mode: string, synchronous: string, busy_timeout: int, wal_autocheckpoint: int, sqlite_version: string} $configuration
     * @param ?string                                                                                                              $startupWarning non-null only when automatic broker startup page-size conversion was deferred after a recoverable error
     */
    private function __construct(
        private readonly SqliteWorkerOperationConnection $connection,
        private readonly OperationExecutor $executor,
        private readonly array $configuration,
        private readonly ProtocolLimits $limits,
        private readonly ?string $startupWarning,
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
        SqliteSecureDeleteMode $secureDelete = SqliteSecureDeleteMode::Fast,
    ): self {
        return self::openConfigured($path, $synchronous, $cancellation, $workerOperation, $limits ?? ProtocolLimits::defaults(), $connector, $secureDelete, false);
    }

    /**
     * Opens storage for the broker under its lifetime locks, converting eligible legacy 4,096-byte queue databases to 1,024-byte pages before readiness.
     *
     * @internal
     *
     * @param class-string<Operation> $workerOperation
     */
    public static function openForBroker(
        string $path,
        SqliteSynchronousMode $synchronous,
        ?Cancellation $cancellation,
        string $workerOperation,
        ProtocolLimits $limits,
        SqliteConnector $connector,
        SqliteSecureDeleteMode $secureDelete,
    ): self {
        return self::openConfigured($path, $synchronous, $cancellation, $workerOperation, $limits, $connector, $secureDelete, true);
    }

    /** Transfers an acquired connection. Optional cancellation also bounds readback/schema initialization. */
    public static function fromConnection(SqliteWorkerOperationConnection $connection, SqliteSynchronousMode $synchronous, ?Cancellation $cancellation = null, ?ProtocolLimits $limits = null): self
    {
        return self::initializeConnection($connection, $synchronous, $cancellation, $limits ?? ProtocolLimits::defaults(), null, false);
    }

    public function startupWarning(): ?string
    {
        return $this->startupWarning;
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

    /**
     * @param class-string<Operation> $workerOperation
     */
    private static function openConfigured(
        string $path,
        SqliteSynchronousMode $synchronous,
        ?Cancellation $cancellation,
        string $workerOperation,
        ProtocolLimits $limits,
        SqliteConnector $connector,
        SqliteSecureDeleteMode $secureDelete,
        bool $migrateLegacyPageSize,
    ): self {
        if ('' === $path || ':memory:' === $path) {
            throw new \InvalidArgumentException('Queue storage requires a database file path.');
        }
        $config = (new SqliteConfig($path))
            ->withJournalMode(SqliteJournalMode::Wal)
            ->withSynchronousMode(match ($synchronous) {
                SqliteSynchronousMode::Normal => DriverSynchronousMode::Normal,
                SqliteSynchronousMode::Full => DriverSynchronousMode::Full,
            })
            ->withTransactionMode(SqliteTransactionMode::Immediate)
            ->withBusyTimeout(self::BUSY_TIMEOUT_MILLISECONDS)
            ->withPragma('page_size', self::PAGE_SIZE_BYTES)
            ->withPragma('secure_delete', match ($secureDelete) {
                SqliteSecureDeleteMode::Fast => self::SECURE_DELETE_PRAGMA_FAST_VALUE,
                SqliteSecureDeleteMode::On => self::SECURE_DELETE_PRAGMA_ON,
            })
            ->withPragma('wal_autocheckpoint', self::walAutocheckpointPages(self::PAGE_SIZE_BYTES))
            ->withWorkerOperations([QueueWorkerProtocol::OPERATION_NAME => $workerOperation]);

        return self::initializeConnection($connector->connect($config, $cancellation), $synchronous, $cancellation, $limits, $secureDelete, $migrateLegacyPageSize);
    }

    /**
     * @param ?SqliteSecureDeleteMode $configuredSecureDelete non-null only when open()/openForBroker() owns connection pragmas; fromConnection() leaves caller pragmas untouched
     */
    private static function initializeConnection(
        SqliteWorkerOperationConnection $connection,
        SqliteSynchronousMode $synchronous,
        ?Cancellation $cancellation,
        ProtocolLimits $limits,
        ?SqliteSecureDeleteMode $configuredSecureDelete,
        bool $migrateLegacyPageSize,
    ): self {
        $initialization = async(static function () use ($connection, $synchronous, $cancellation, $limits, $configuredSecureDelete, $migrateLegacyPageSize): self {
            $sqliteVersion = (string) self::scalar($connection, 'SELECT sqlite_version()');
            if (version_compare($sqliteVersion, self::SQLITE_MINIMUM_VERSION, '<')) {
                throw new \RuntimeException('SQLite '.self::SQLITE_MINIMUM_VERSION.' or newer is required.');
            }
            if ('wal' !== strtolower((string) self::scalar($connection, 'PRAGMA journal_mode'))) {
                throw new \RuntimeException('Queue storage requires effective file-backed WAL mode.');
            }
            if (self::effectiveSynchronousMode($connection) !== $synchronous) {
                throw new \RuntimeException('Effective synchronous mode does not match the configured mode.');
            }
            $startupWarning = null;
            if (null !== $configuredSecureDelete) {
                self::assertSecureDeleteMode($connection, $configuredSecureDelete);
                if ($migrateLegacyPageSize && self::isEligibleForPageSizeMigration($connection)) {
                    $startupWarning = self::migrateLegacyPageSize($connection, $synchronous, $configuredSecureDelete, $cancellation);
                }
                $pageSize = (int) self::scalar($connection, 'PRAGMA page_size');
                if ($pageSize > 0 && self::PAGE_SIZE_BYTES !== $pageSize) {
                    self::scalar($connection, 'PRAGMA wal_autocheckpoint = '.self::walAutocheckpointPages($pageSize));
                }
                self::assertSecureDeleteMode($connection, $configuredSecureDelete);
            }
            $configuration = [
                'journal_mode' => (string) self::scalar($connection, 'PRAGMA journal_mode'),
                'synchronous' => self::effectiveSynchronousMode($connection)->value,
                'busy_timeout' => (int) self::scalar($connection, 'PRAGMA busy_timeout'),
                'wal_autocheckpoint' => (int) self::scalar($connection, 'PRAGMA wal_autocheckpoint'),
                'sqlite_version' => $sqliteVersion,
            ];
            if ($configuration['synchronous'] !== $synchronous->value) {
                throw new \RuntimeException('Effective synchronous mode does not match the configured mode.');
            }
            if ('wal' !== $configuration['journal_mode']) {
                throw new \RuntimeException('Queue storage requires effective file-backed WAL mode.');
            }
            $connection->executeScript(QueueSql::SCHEMA_SQL);
            $executor = $connection->createWorkerOperationExecutor($limits->maximumResultBytes(), QueueWorkerProtocol::MAXIMUM_RESULT_ROWS);

            return new self($connection, $executor, $configuration, $limits, $startupWarning);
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

    private static function isEligibleForPageSizeMigration(SqliteWorkerOperationConnection $connection): bool
    {
        if (self::LEGACY_PAGE_SIZE_BYTES !== (int) self::scalar($connection, 'PRAGMA page_size')) {
            return false;
        }
        $tables = self::columnValues($connection, "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT GLOB 'sqlite_*' ORDER BY name", 'name');
        if (['queue_messages'] !== $tables) {
            return false;
        }
        $columns = self::columnValues($connection, 'PRAGMA table_info(queue_messages)', 'name');
        sort($columns);

        return self::EXPECTED_QUEUE_COLUMNS === $columns;
    }

    private static function migrateLegacyPageSize(
        SqliteWorkerOperationConnection $connection,
        SqliteSynchronousMode $synchronous,
        SqliteSecureDeleteMode $secureDelete,
        ?Cancellation $cancellation,
    ): ?string {
        $cancellation?->throwIfRequested();
        $leftWal = false;
        $restoredAfterVacuum = false;
        try {
            // Avoid burning the startup budget on SQLite's two-phase TRUNCATE busy waits when an external reader holds the WAL.
            self::scalar($connection, 'PRAGMA busy_timeout = 0');
            try {
                $checkpoint = self::checkpointTruncateRow($connection);
                if (0 !== $checkpoint[0] || $checkpoint[1] < 0 || $checkpoint[2] !== $checkpoint[1]) {
                    self::scalar($connection, 'PRAGMA busy_timeout = '.self::BUSY_TIMEOUT_MILLISECONDS);
                    self::verifyHealthyLegacyFallback($connection, $synchronous, $secureDelete, $cancellation);

                    return 'Deferred 4,096-byte to 1,024-byte page_size conversion because WAL checkpoint was busy; continuing in verified 4,096-byte WAL mode and retrying on next broker start.';
                }

                $cancellation?->throwIfRequested();
                if ('delete' !== strtolower((string) self::scalar($connection, 'PRAGMA journal_mode = DELETE'))) {
                    self::scalar($connection, 'PRAGMA busy_timeout = '.self::BUSY_TIMEOUT_MILLISECONDS);
                    self::verifyHealthyLegacyFallback($connection, $synchronous, $secureDelete, $cancellation);

                    return 'Deferred 4,096-byte to 1,024-byte page_size conversion because journal_mode could not leave WAL; continuing in verified 4,096-byte WAL mode and retrying on next broker start.';
                }
                $leftWal = true;
            } finally {
                if (!$connection->isClosed() && (null === $cancellation || !$cancellation->isRequested())) {
                    try {
                        self::scalar($connection, 'PRAGMA busy_timeout = '.self::BUSY_TIMEOUT_MILLISECONDS);
                    } catch (\Throwable) {
                    }
                }
            }
            if (self::effectiveSynchronousMode($connection) !== $synchronous) {
                throw new \RuntimeException('Effective synchronous mode changed during page_size conversion.');
            }
            $cancellation?->throwIfRequested();
            $connection->query('PRAGMA page_size = '.self::PAGE_SIZE_BYTES)->close();
            $connection->query('VACUUM')->close();
            $cancellation?->throwIfRequested();
            if ('wal' !== strtolower((string) self::scalar($connection, 'PRAGMA journal_mode = WAL'))) {
                throw new \RuntimeException('Could not restore WAL journal mode after page_size conversion.');
            }
            $leftWal = false;
            $restoredAfterVacuum = true;
            if (self::PAGE_SIZE_BYTES !== (int) self::scalar($connection, 'PRAGMA page_size')) {
                throw new \RuntimeException('Database page_size did not convert to 1,024 bytes.');
            }
            if (self::effectiveSynchronousMode($connection) !== $synchronous) {
                throw new \RuntimeException('Effective synchronous mode does not match the configured mode after page_size conversion.');
            }
            self::assertSecureDeleteMode($connection, $secureDelete);
            if (self::BUSY_TIMEOUT_MILLISECONDS !== (int) self::scalar($connection, 'PRAGMA busy_timeout')) {
                throw new \RuntimeException('SQLite busy_timeout did not restore after page_size conversion.');
            }
            $targetAutocheckpoint = self::walAutocheckpointPages(self::PAGE_SIZE_BYTES);
            self::scalar($connection, 'PRAGMA wal_autocheckpoint = '.$targetAutocheckpoint);
            if ($targetAutocheckpoint !== (int) self::scalar($connection, 'PRAGMA wal_autocheckpoint')) {
                throw new \RuntimeException('WAL autocheckpoint did not align after page_size conversion.');
            }
            if ('ok' !== strtolower((string) self::scalar($connection, 'PRAGMA integrity_check'))) {
                throw new \RuntimeException('SQLite integrity_check failed after page_size conversion.');
            }

            return null;
        } catch (\Throwable $error) {
            if ($restoredAfterVacuum || $error instanceof CancelledException || $error instanceof SqliteConnectionException || (null !== $cancellation && $cancellation->isRequested())) {
                if ($leftWal && !$connection->isClosed() && (null === $cancellation || !$cancellation->isRequested())) {
                    try {
                        self::scalar($connection, 'PRAGMA journal_mode = WAL');
                    } catch (\Throwable) {
                    }
                }

                throw $error;
            }
            try {
                if ($leftWal && 'wal' !== strtolower((string) self::scalar($connection, 'PRAGMA journal_mode = WAL'))) {
                    throw new \RuntimeException('Could not restore WAL journal mode after failed page_size conversion.');
                }
                self::scalar($connection, 'PRAGMA busy_timeout = '.self::BUSY_TIMEOUT_MILLISECONDS);
                self::verifyHealthyLegacyFallback($connection, $synchronous, $secureDelete, $cancellation);
            } catch (\Throwable) {
                throw $error;
            }

            return 'Deferred 4,096-byte to 1,024-byte page_size conversion after recoverable error ('.$error->getMessage().'); continuing in verified 4,096-byte WAL mode and retrying on next broker start.';
        }
    }

    private static function verifyHealthyLegacyFallback(
        SqliteWorkerOperationConnection $connection,
        SqliteSynchronousMode $synchronous,
        SqliteSecureDeleteMode $secureDelete,
        ?Cancellation $cancellation,
    ): void {
        $cancellation?->throwIfRequested();
        if ('wal' !== strtolower((string) self::scalar($connection, 'PRAGMA journal_mode'))) {
            throw new \RuntimeException('Database is not in WAL mode after deferred page_size conversion.');
        }
        if (self::effectiveSynchronousMode($connection) !== $synchronous) {
            throw new \RuntimeException('Effective synchronous mode does not match after deferred page_size conversion.');
        }
        self::assertSecureDeleteMode($connection, $secureDelete);
        if (self::BUSY_TIMEOUT_MILLISECONDS !== (int) self::scalar($connection, 'PRAGMA busy_timeout')) {
            throw new \RuntimeException('SQLite busy_timeout did not restore after deferred page_size conversion.');
        }
        if (self::LEGACY_PAGE_SIZE_BYTES !== (int) self::scalar($connection, 'PRAGMA page_size')) {
            throw new \RuntimeException('Unexpected database page_size after deferred page_size conversion.');
        }
        $targetAutocheckpoint = self::walAutocheckpointPages(self::LEGACY_PAGE_SIZE_BYTES);
        self::scalar($connection, 'PRAGMA wal_autocheckpoint = '.$targetAutocheckpoint);
        if ($targetAutocheckpoint !== (int) self::scalar($connection, 'PRAGMA wal_autocheckpoint')) {
            throw new \RuntimeException('WAL autocheckpoint did not align after deferred page_size conversion.');
        }
        if ('ok' !== strtolower((string) self::scalar($connection, 'PRAGMA integrity_check'))) {
            throw new \RuntimeException('SQLite integrity_check failed after deferred page_size conversion.');
        }
        $cancellation?->throwIfRequested();
    }

    private static function effectiveSynchronousMode(SqliteWorkerOperationConnection $connection): SqliteSynchronousMode
    {
        return match (self::scalar($connection, 'PRAGMA synchronous')) {
            1 => SqliteSynchronousMode::Normal,
            2 => SqliteSynchronousMode::Full,
            default => throw new \RuntimeException('Effective synchronous mode must be normal or full.'),
        };
    }

    private static function assertSecureDeleteMode(SqliteWorkerOperationConnection $connection, SqliteSecureDeleteMode $expected): void
    {
        $expectedValue = match ($expected) {
            SqliteSecureDeleteMode::On => self::SECURE_DELETE_PRAGMA_ON,
            SqliteSecureDeleteMode::Fast => self::SECURE_DELETE_PRAGMA_FAST,
        };
        if ($expectedValue !== (int) self::scalar($connection, 'PRAGMA secure_delete')) {
            throw new \RuntimeException('Effective secure_delete mode does not match the configured mode.');
        }
    }

    /** @return array{int, int, int} */
    private static function checkpointTruncateRow(SqliteWorkerOperationConnection $connection): array
    {
        $result = $connection->query('PRAGMA wal_checkpoint(TRUNCATE)');
        try {
            $row = $result->fetchRow();
            if (null === $row) {
                throw new \RuntimeException('SQLite WAL checkpoint returned no row.');
            }
            $values = array_values($row);
            if (\count($values) < 3) {
                throw new \RuntimeException('SQLite WAL checkpoint returned an incomplete row.');
            }

            return [(int) $values[0], (int) $values[1], (int) $values[2]];
        } finally {
            $result->close();
        }
    }

    /** @return list<string> */
    private static function columnValues(SqliteWorkerOperationConnection $connection, string $sql, string $column): array
    {
        $result = $connection->query($sql);
        $values = [];
        try {
            while (null !== ($row = $result->fetchRow())) {
                if (!\array_key_exists($column, $row) || !\is_string($row[$column])) {
                    throw new \RuntimeException('SQLite schema query returned an unexpected column value.');
                }
                $values[] = $row[$column];
            }
        } finally {
            $result->close();
        }

        return $values;
    }

    /** @param positive-int $pageSize */
    private static function walAutocheckpointPages(int $pageSize): int
    {
        return max(1, intdiv(self::WAL_AUTOCHECKPOINT_BYTES, $pageSize));
    }

    /** SQLite reads mutable state; checkpoint pragmas also change it.
     * @phpstan-impure
     */
    private static function scalar(SqliteWorkerOperationConnection $connection, string $sql): mixed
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
