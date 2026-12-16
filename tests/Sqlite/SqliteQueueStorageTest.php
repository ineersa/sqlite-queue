<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Tests\Sqlite;

use Amp\DeferredCancellation;
use Amp\DeferredFuture;
use Amp\Parallel\Context\ProcessContext;
use Amp\Parallel\Context\ProcessContextFactory;
use Amp\Process\Process;
use Amp\TimeoutCancellation;
use Fabpot\Amp\Sqlite\SqliteConfig;
use Fabpot\Amp\Sqlite\SqliteConnector;
use Fabpot\Amp\Sqlite\SqliteJournalMode;
use Fabpot\Amp\Sqlite\Worker\Mode;
use Fabpot\Amp\Sqlite\Worker\OperationExecutor;
use Ineersa\SqliteQueue\Broker\Broker;
use Ineersa\SqliteQueue\Broker\BrokerFactory;
use Ineersa\SqliteQueue\Client;
use Ineersa\SqliteQueue\Command\BrokerCommand;
use Ineersa\SqliteQueue\Sqlite\MaintenanceOutcomeEnum;
use Ineersa\SqliteQueue\Sqlite\QueueSql;
use Ineersa\SqliteQueue\Sqlite\QueueWorkerOperation;
use Ineersa\SqliteQueue\Sqlite\QueueWorkerProtocol;
use Ineersa\SqliteQueue\Sqlite\SettlementResultEnum;
use Ineersa\SqliteQueue\Sqlite\SqliteQueueStorage;
use Ineersa\SqliteQueue\Sqlite\SqliteSecureDeleteMode;
use Ineersa\SqliteQueue\Sqlite\SqliteSynchronousMode;
use Ineersa\SqliteQueue\Tests\Support\ClockFile;
use Ineersa\SqliteQueue\Tests\Support\ConfigurationWorkerOperation;
use Ineersa\SqliteQueue\Tests\Support\ControlledQueueWorkerOperation;
use Ineersa\SqliteQueue\Tests\Support\IsolatedDatabase;
use Ineersa\SqliteQueue\Tests\Support\RecordingContextFactory;
use Ineersa\SqliteQueue\Tests\Support\ShortUnixEndpoint;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\BufferedOutput;

use function Amp\async;

final class SqliteQueueStorageTest extends TestCase
{
    private const int NEW_DATABASE_PAGE_SIZE_BYTES = 1_024;
    private const int CUSTOM_DATABASE_PAGE_SIZE_BYTES = 2_048;
    private const int LEGACY_DATABASE_PAGE_SIZE_BYTES = 4_096;
    private const int SECURE_DELETE_ON_MODE = 1;
    private const int SECURE_DELETE_FAST_MODE = 2;
    private const int NEW_DATABASE_WAL_AUTOCHECKPOINT_PAGES = 4_000;
    private const int CUSTOM_DATABASE_WAL_AUTOCHECKPOINT_PAGES = 2_000;
    private const int LEGACY_DATABASE_WAL_AUTOCHECKPOINT_PAGES = 1_000;
    private const int CALLER_WAL_AUTOCHECKPOINT_PAGES = 777;
    private const int MAINTENANCE_PAYLOAD_BYTES = 2_097_152;
    private const int FIXED_NOW_MILLISECONDS = 1_700_000_000_000;
    private const int PENDING_AVAILABLE_AT_MILLISECONDS = 1_700_000_060_000;
    private const int RESERVED_UNTIL_MILLISECONDS = 1_700_000_090_000;
    private const int VISIBILITY_TIMEOUT_MILLISECONDS = 5_000;
    private const int SQLITE_CHANGE_COUNTER_OFFSET = 24;
    private const int SQLITE_CHANGE_COUNTER_BYTES = 4;

    public function testOpenReportsConfiguredSynchronousModeAndClosesCleanly(): void
    {
        $database = new IsolatedDatabase();
        try {
            $storage = SqliteQueueStorage::open($database->path(), SqliteSynchronousMode::Normal);
            try {
                $this->assertSame(SqliteSynchronousMode::Normal, $storage->synchronousMode());
                $configuration = $storage->configuration();
                $this->assertSame('wal', strtolower((string) $configuration['journal_mode']));
                $this->assertSame(SqliteSynchronousMode::Normal->value, $configuration['synchronous']);
                $this->assertSame(self::NEW_DATABASE_WAL_AUTOCHECKPOINT_PAGES, $configuration['wal_autocheckpoint']);
            } finally {
                $storage->close();
            }
        } finally {
            $database->remove();
        }
    }

    public function testOpenConfiguresNewDatabasePageSizeSecureDeleteAndReopen(): void
    {
        $database = new IsolatedDatabase();
        try {
            $storage = SqliteQueueStorage::open($database->path(), workerOperation: ConfigurationWorkerOperation::class);
            try {
                $this->assertSame(self::NEW_DATABASE_PAGE_SIZE_BYTES, $this->workerPragma($storage, 'page_size'));
                $this->assertSame(self::SECURE_DELETE_FAST_MODE, $this->workerPragma($storage, 'secure_delete'));
                $this->assertSame(self::NEW_DATABASE_WAL_AUTOCHECKPOINT_PAGES, $storage->configuration()['wal_autocheckpoint']);
            } finally {
                $storage->close();
            }

            $reopened = SqliteQueueStorage::open($database->path(), workerOperation: ConfigurationWorkerOperation::class);
            try {
                $this->assertSame(self::NEW_DATABASE_PAGE_SIZE_BYTES, $this->workerPragma($reopened, 'page_size'));
                $this->assertSame(self::SECURE_DELETE_FAST_MODE, $this->workerPragma($reopened, 'secure_delete'));
                $this->assertSame(self::NEW_DATABASE_WAL_AUTOCHECKPOINT_PAGES, $reopened->configuration()['wal_autocheckpoint']);
            } finally {
                $reopened->close();
            }
        } finally {
            $database->remove();
        }
    }

    public function testOpenSupportsExplicitSecureDeleteOnModeForNewAndLegacyDatabases(): void
    {
        $database = new IsolatedDatabase();
        try {
            $storage = SqliteQueueStorage::open(
                $database->path(),
                workerOperation: ConfigurationWorkerOperation::class,
                secureDelete: SqliteSecureDeleteMode::On,
            );
            try {
                $this->assertSame(self::NEW_DATABASE_PAGE_SIZE_BYTES, $this->workerPragma($storage, 'page_size'));
                $this->assertSame(self::SECURE_DELETE_ON_MODE, $this->workerPragma($storage, 'secure_delete'));
                $this->assertSame(self::NEW_DATABASE_WAL_AUTOCHECKPOINT_PAGES, $storage->configuration()['wal_autocheckpoint']);
            } finally {
                $storage->close();
            }

            $reopenedFast = SqliteQueueStorage::open($database->path(), workerOperation: ConfigurationWorkerOperation::class);
            try {
                $this->assertSame(self::SECURE_DELETE_FAST_MODE, $this->workerPragma($reopenedFast, 'secure_delete'));
            } finally {
                $reopenedFast->close();
            }
        } finally {
            $database->remove();
        }
    }

    public function testOpenPreservesLegacyDatabasePageSizeAlignsCheckpointAndMaintainsCleanly(): void
    {
        $database = new IsolatedDatabase();
        $previousClock = getenv(ClockFile::ENVIRONMENT_VARIABLE);
        try {
            $legacy = new \SQLite3($database->path());
            $legacy->enableExceptions(true);
            try {
                $legacy->exec('PRAGMA page_size = '.self::LEGACY_DATABASE_PAGE_SIZE_BYTES);
                $legacy->exec('PRAGMA journal_mode = WAL');
                $legacy->exec(QueueSql::SCHEMA_SQL);
                $legacy->exec("INSERT INTO queue_messages (queue, body, headers, available_at) VALUES ('pending', X'6f6b', X'', ".self::PENDING_AVAILABLE_AT_MILLISECONDS.')');
                $legacy->exec("INSERT INTO queue_messages (queue, body, headers, available_at) VALUES ('garbage', zeroblob(".self::MAINTENANCE_PAYLOAD_BYTES."), X'', 0)");
                $legacy->exec("DELETE FROM queue_messages WHERE queue = 'garbage'");
                $legacy->exec('PRAGMA wal_checkpoint(TRUNCATE)');
            } finally {
                $legacy->close();
            }

            $storage = SqliteQueueStorage::open($database->path(), workerOperation: ConfigurationWorkerOperation::class);
            try {
                $this->assertSame(self::LEGACY_DATABASE_PAGE_SIZE_BYTES, $this->workerPragma($storage, 'page_size'));
                $this->assertSame(self::SECURE_DELETE_FAST_MODE, $this->workerPragma($storage, 'secure_delete'));
                $this->assertSame(self::LEGACY_DATABASE_WAL_AUTOCHECKPOINT_PAGES, $storage->configuration()['wal_autocheckpoint']);
            } finally {
                $storage->close();
            }

            ClockFile::configure($database->path(), self::FIXED_NOW_MILLISECONDS);
            $operational = SqliteQueueStorage::open($database->path(), workerOperation: ControlledQueueWorkerOperation::class);
            try {
                $this->assertSame(self::LEGACY_DATABASE_WAL_AUTOCHECKPOINT_PAGES, $operational->configuration()['wal_autocheckpoint']);
                $id = $operational->insert('jobs', 'after-reopen', '', 0);
                $claimed = $operational->claim('jobs', 'owner', 'epoch', 'token', self::VISIBILITY_TIMEOUT_MILLISECONDS);
                $this->assertNotNull($claimed);
                $this->assertSame($id, $claimed['id']);
                $this->assertSame('after-reopen', $claimed['body']);
                $this->assertSame(SettlementResultEnum::Settled, $operational->settle($id, 'token', 'owner', 'epoch'));
                $cancellation = new DeferredCancellation();
                $maintenance = $operational->maintain($cancellation->getCancellation());
                $this->assertSame(MaintenanceOutcomeEnum::Completed, $maintenance->outcome, $maintenance->error ?? 'No SQLite error');
            } finally {
                $operational->close();
            }

            $check = new \SQLite3($database->path());
            try {
                $this->assertSame(self::LEGACY_DATABASE_PAGE_SIZE_BYTES, $check->querySingle('PRAGMA page_size'));
                $this->assertSame(1, $check->querySingle('SELECT count(*) FROM queue_messages'));
                $this->assertSame(1, $check->querySingle("SELECT count(*) FROM queue_messages WHERE queue = 'pending'"));
                $this->assertSame('ok', $check->querySingle('PRAGMA integrity_check'));
            } finally {
                $check->close();
            }
        } finally {
            putenv(false === $previousClock ? ClockFile::ENVIRONMENT_VARIABLE : ClockFile::ENVIRONMENT_VARIABLE.'='.$previousClock);
            $database->remove();
        }
    }

    public function testBrokerStartupAutomaticallyConvertsLegacyDatabasePreservingDataAndSkipsSecondStart(): void
    {
        $database = new IsolatedDatabase();
        $endpointResource = new ShortUnixEndpoint('migrate.sock');
        $pendingBody = "\x00\xffpending-body\x00";
        $pendingHeaders = "\xff\x00headers";
        $reservedBody = str_repeat("\x01\x02", 4_096);
        $reservedHeaders = '{"reserved":true}';
        $token = str_repeat('a', 64);
        $owner = str_repeat('b', 64);
        $epoch = str_repeat('c', 64);
        try {
            $legacy = new \SQLite3($database->path());
            $legacy->enableExceptions(true);
            try {
                $legacy->exec('PRAGMA page_size = '.self::LEGACY_DATABASE_PAGE_SIZE_BYTES);
                $legacy->exec('PRAGMA journal_mode = WAL');
                $legacy->exec(QueueSql::SCHEMA_SQL);
                $insert = $legacy->prepare('INSERT INTO queue_messages (queue, body, headers, available_at, reserved_until, reservation_token, owner_id, broker_epoch) VALUES (?, ?, ?, ?, ?, ?, ?, ?)');
                $insert->bindValue(1, 'emails', \SQLITE3_TEXT);
                $insert->bindValue(2, $pendingBody, \SQLITE3_BLOB);
                $insert->bindValue(3, $pendingHeaders, \SQLITE3_BLOB);
                $insert->bindValue(4, self::PENDING_AVAILABLE_AT_MILLISECONDS, \SQLITE3_INTEGER);
                $insert->bindValue(5, null, \SQLITE3_NULL);
                $insert->bindValue(6, null, \SQLITE3_NULL);
                $insert->bindValue(7, null, \SQLITE3_NULL);
                $insert->bindValue(8, null, \SQLITE3_NULL);
                $insert->execute();

                $insert->bindValue(1, 'jobs', \SQLITE3_TEXT);
                $insert->bindValue(2, $reservedBody, \SQLITE3_BLOB);
                $insert->bindValue(3, $reservedHeaders, \SQLITE3_BLOB);
                $insert->bindValue(4, self::FIXED_NOW_MILLISECONDS, \SQLITE3_INTEGER);
                $insert->bindValue(5, self::RESERVED_UNTIL_MILLISECONDS, \SQLITE3_INTEGER);
                $insert->bindValue(6, $token, \SQLITE3_TEXT);
                $insert->bindValue(7, $owner, \SQLITE3_TEXT);
                $insert->bindValue(8, $epoch, \SQLITE3_TEXT);
                $insert->execute();

                $legacy->exec("INSERT INTO queue_messages (queue, body, headers, available_at) VALUES ('ephemeral', zeroblob(65536), X'', 0)");
                $legacy->exec("DELETE FROM queue_messages WHERE queue = 'ephemeral'");
            } finally {
                $legacy->close();
            }
            chmod($database->path(), 0o600);

            $broker = (new BrokerFactory(
                $database->path(),
                $endpointResource->path(),
                synchronous: SqliteSynchronousMode::Full,
                workerOperation: ConfigurationWorkerOperation::class,
                secureDelete: SqliteSecureDeleteMode::On,
            ))->create();
            $this->assertNull($broker->startupWarning());
            $storage = $this->brokerStorage($broker);
            $this->assertSame(self::NEW_DATABASE_PAGE_SIZE_BYTES, $this->workerPragma($storage, 'page_size'));
            $this->assertSame(self::SECURE_DELETE_ON_MODE, $this->workerPragma($storage, 'secure_delete'));
            $this->assertSame(2, $this->workerPragma($storage, 'synchronous'));
            $this->assertSame(self::NEW_DATABASE_WAL_AUTOCHECKPOINT_PAGES, $storage->configuration()['wal_autocheckpoint']);
            $this->assertSame(0, $broker->run(static fn () => $broker->stop()));

            $check = new \SQLite3($database->path());
            try {
                $this->assertSame(self::NEW_DATABASE_PAGE_SIZE_BYTES, $check->querySingle('PRAGMA page_size'));
                $this->assertSame('wal', strtolower((string) $check->querySingle('PRAGMA journal_mode')));
                $this->assertSame('ok', $check->querySingle('PRAGMA integrity_check'));
                $this->assertSame(3, $check->querySingle("SELECT seq FROM sqlite_sequence WHERE name = 'queue_messages'"));
                $this->assertSame(2, $check->querySingle('SELECT count(*) FROM queue_messages'));
                $rows = $check->query('SELECT id, queue, body, headers, available_at, reserved_until, reservation_token, owner_id, broker_epoch FROM queue_messages ORDER BY id');
                $this->assertSame([
                    'id' => 1,
                    'queue' => 'emails',
                    'body' => $pendingBody,
                    'headers' => $pendingHeaders,
                    'available_at' => self::PENDING_AVAILABLE_AT_MILLISECONDS,
                    'reserved_until' => null,
                    'reservation_token' => null,
                    'owner_id' => null,
                    'broker_epoch' => null,
                ], $rows->fetchArray(\SQLITE3_ASSOC));
                $this->assertSame([
                    'id' => 2,
                    'queue' => 'jobs',
                    'body' => $reservedBody,
                    'headers' => $reservedHeaders,
                    'available_at' => self::FIXED_NOW_MILLISECONDS,
                    'reserved_until' => self::RESERVED_UNTIL_MILLISECONDS,
                    'reservation_token' => $token,
                    'owner_id' => $owner,
                    'broker_epoch' => $epoch,
                ], $rows->fetchArray(\SQLITE3_ASSOC));
                $rows->finalize();
            } finally {
                $check->close();
            }

            // A second start on the already-1 KiB database must skip rewrite and journal switching.
            $changeCounterBefore = $this->sqliteChangeCounter($database->path());
            $second = (new BrokerFactory(
                $database->path(),
                $endpointResource->path(),
                workerOperation: ConfigurationWorkerOperation::class,
            ))->create();
            $this->assertNull($second->startupWarning());
            $secondStorage = $this->brokerStorage($second);
            $this->assertSame(self::NEW_DATABASE_PAGE_SIZE_BYTES, $this->workerPragma($secondStorage, 'page_size'));
            $this->assertSame(self::SECURE_DELETE_FAST_MODE, $this->workerPragma($secondStorage, 'secure_delete'));
            $this->assertSame(self::NEW_DATABASE_WAL_AUTOCHECKPOINT_PAGES, $secondStorage->configuration()['wal_autocheckpoint']);
            $this->assertSame(0, $second->run(static fn () => $second->stop()));
            $this->assertSame($changeCounterBefore, $this->sqliteChangeCounter($database->path()));
        } finally {
            $endpointResource->remove();
            $database->remove();
        }
    }

    public function testBrokerStartupSkipsUnrelatedAndCustomPageSizeDatabases(): void
    {
        $unrelated = new IsolatedDatabase();
        $custom = new IsolatedDatabase();
        $endpointResource = new ShortUnixEndpoint('skip-mig.sock');
        try {
            $db = new \SQLite3($unrelated->path());
            $db->enableExceptions(true);
            try {
                $db->exec('PRAGMA page_size = '.self::LEGACY_DATABASE_PAGE_SIZE_BYTES);
                $db->exec('PRAGMA journal_mode = WAL');
                $db->exec(QueueSql::SCHEMA_SQL);
                $db->exec('CREATE TABLE sqliteAudit (label TEXT NOT NULL)');
                $db->exec("INSERT INTO sqliteAudit (rowid, label) VALUES (99, 'keep-me')");
                $db->exec('PRAGMA wal_checkpoint(TRUNCATE)');
            } finally {
                $db->close();
            }
            chmod($unrelated->path(), 0o600);

            $broker = (new BrokerFactory($unrelated->path(), $endpointResource->path()))->create();
            $this->assertNull($broker->startupWarning());
            $this->assertSame(self::LEGACY_DATABASE_WAL_AUTOCHECKPOINT_PAGES, $this->brokerStorage($broker)->configuration()['wal_autocheckpoint']);
            $this->assertSame(0, $broker->run(static fn () => $broker->stop()));

            $check = new \SQLite3($unrelated->path());
            try {
                $this->assertSame(self::LEGACY_DATABASE_PAGE_SIZE_BYTES, $check->querySingle('PRAGMA page_size'));
                $this->assertSame([
                    'rowid' => 99,
                    'label' => 'keep-me',
                ], $check->querySingle('SELECT rowid, label FROM sqliteAudit', true));
            } finally {
                $check->close();
            }

            $customDb = new \SQLite3($custom->path());
            $customDb->enableExceptions(true);
            try {
                $customDb->exec('PRAGMA page_size = '.self::CUSTOM_DATABASE_PAGE_SIZE_BYTES);
                $customDb->exec('PRAGMA journal_mode = WAL');
                $customDb->exec(QueueSql::SCHEMA_SQL);
                $customDb->exec('PRAGMA wal_checkpoint(TRUNCATE)');
            } finally {
                $customDb->close();
            }
            chmod($custom->path(), 0o600);

            $customBroker = (new BrokerFactory($custom->path(), $endpointResource->path()))->create();
            $this->assertNull($customBroker->startupWarning());
            $this->assertSame(self::CUSTOM_DATABASE_WAL_AUTOCHECKPOINT_PAGES, $this->brokerStorage($customBroker)->configuration()['wal_autocheckpoint']);
            $this->assertSame(0, $customBroker->run(static fn () => $customBroker->stop()));

            $checkCustom = new \SQLite3($custom->path());
            try {
                $this->assertSame(self::CUSTOM_DATABASE_PAGE_SIZE_BYTES, $checkCustom->querySingle('PRAGMA page_size'));
            } finally {
                $checkCustom->close();
            }
        } finally {
            $endpointResource->remove();
            $unrelated->remove();
            $custom->remove();
        }
    }

    public function testBrokerStartupDefersLockedLegacyConversionWithWarningAndRetriesOnNextStart(): void
    {
        $database = new IsolatedDatabase();
        $endpointResource = new ShortUnixEndpoint('busy-mig.sock');
        try {
            $seed = new \SQLite3($database->path());
            $seed->enableExceptions(true);
            try {
                $seed->exec('PRAGMA page_size = '.self::LEGACY_DATABASE_PAGE_SIZE_BYTES);
                $seed->exec('PRAGMA journal_mode = WAL');
                $seed->exec(QueueSql::SCHEMA_SQL);
                $seed->exec("INSERT INTO queue_messages (queue, body, headers, available_at) VALUES ('pending', X'6f6b', X'', ".self::PENDING_AVAILABLE_AT_MILLISECONDS.')');
            } finally {
                $seed->close();
            }
            chmod($database->path(), 0o600);

            // An external reader holds a WAL snapshot while a new frame exists, forcing wal_checkpoint(TRUNCATE) busy.
            $reader = new \SQLite3($database->path());
            $reader->enableExceptions(true);
            try {
                $reader->exec('BEGIN');
                $this->assertSame(1, $reader->querySingle('SELECT count(*) FROM queue_messages'));

                $writer = new \SQLite3($database->path());
                $writer->enableExceptions(true);
                try {
                    $writer->exec("INSERT INTO queue_messages (queue, body, headers, available_at) VALUES ('wal-frame', X'77', X'', ".self::PENDING_AVAILABLE_AT_MILLISECONDS.')');
                } finally {
                    $writer->close();
                }

                // Pre-cancelled startup must fail closed without binding socket or rewriting the database.
                $cancelled = new DeferredCancellation();
                $cancelled->cancel();
                try {
                    (new BrokerFactory($database->path(), $endpointResource->path(), cancellation: $cancelled->getCancellation()))->create();
                    $this->fail('Cancelled startup must fail safely without binding socket.');
                } catch (\Throwable) {
                    $this->assertFileDoesNotExist($endpointResource->path());
                }

                // Within the startup budget, busy checkpoint defers cleanly with a warning and retains 4,096-byte WAL mode.
                $deferred = (new BrokerFactory($database->path(), $endpointResource->path()))->create();
                $warning = $deferred->startupWarning();
                $this->assertNotNull($warning);
                $this->assertStringContainsString('Deferred', $warning);
                $this->assertSame(self::LEGACY_DATABASE_WAL_AUTOCHECKPOINT_PAGES, $this->brokerStorage($deferred)->configuration()['wal_autocheckpoint']);
                $this->assertSame(0, $deferred->run(static fn () => $deferred->stop()));
            } finally {
                $reader->exec('ROLLBACK');
                $reader->close();
            }

            // Simulate a legacy database left in DELETE journal mode after an interrupted conversion; next start must recover and convert cleanly.
            $deleteMode = new \SQLite3($database->path());
            $deleteMode->enableExceptions(true);
            try {
                $deleteMode->exec('PRAGMA journal_mode = DELETE');
                $this->assertSame('delete', strtolower((string) $deleteMode->querySingle('PRAGMA journal_mode')));
            } finally {
                $deleteMode->close();
            }

            // On the next start after the lock clears, automatic conversion retries and completes.
            $converted = (new BrokerFactory($database->path(), $endpointResource->path()))->create();
            $this->assertNull($converted->startupWarning());
            $this->assertSame(self::NEW_DATABASE_WAL_AUTOCHECKPOINT_PAGES, $this->brokerStorage($converted)->configuration()['wal_autocheckpoint']);
            $this->assertSame(0, $converted->run(static fn () => $converted->stop()));

            $check = new \SQLite3($database->path());
            try {
                $this->assertSame(self::NEW_DATABASE_PAGE_SIZE_BYTES, $check->querySingle('PRAGMA page_size'));
                $this->assertSame('wal', strtolower((string) $check->querySingle('PRAGMA journal_mode')));
                $this->assertSame(2, $check->querySingle('SELECT count(*) FROM queue_messages'));
                $this->assertSame('ok', $check->querySingle('PRAGMA integrity_check'));
            } finally {
                $check->close();
            }
        } finally {
            $endpointResource->remove();
            $database->remove();
        }
    }

    public function testFromConnectionPreservesCallerWalAutocheckpoint(): void
    {
        $database = new IsolatedDatabase();
        try {
            $connection = (new SqliteConnector())->connect(
                (new SqliteConfig($database->path()))
                    ->withJournalMode(SqliteJournalMode::Wal)
                    ->withPragma('wal_autocheckpoint', self::CALLER_WAL_AUTOCHECKPOINT_PAGES)
                    ->withWorkerOperations([QueueWorkerProtocol::OPERATION_NAME => QueueWorkerOperation::class]),
            );
            $storage = SqliteQueueStorage::fromConnection($connection, SqliteSynchronousMode::Normal);
            try {
                $this->assertSame(self::CALLER_WAL_AUTOCHECKPOINT_PAGES, $storage->configuration()['wal_autocheckpoint']);
            } finally {
                $storage->close();
            }
        } finally {
            $database->remove();
        }
    }

    public function testOpenUsesInjectedConnectorAndSpawnsWorkerProcess(): void
    {
        $database = new IsolatedDatabase();
        $factory = new RecordingContextFactory(new ProcessContextFactory());
        try {
            $storage = SqliteQueueStorage::open(
                $database->path(),
                connector: new SqliteConnector($factory),
            );
            try {
                $this->assertCount(1, $factory->contexts);
                $process = $this->process($factory->contexts[0]);
                $this->assertTrue($process->isRunning());
                $this->assertSame(1, $storage->insert('jobs', 'payload', '', 0));
                $this->assertTrue($process->isRunning());
            } finally {
                $storage->close();
            }
            $this->assertFalse($process->isRunning());
        } finally {
            $database->remove();
        }
    }

    public function testBrokerFactoryUsesInjectedConnectorForWorkerBackedStorage(): void
    {
        $database = new IsolatedDatabase();
        $endpointResource = new ShortUnixEndpoint('factory.sock');
        $factory = new RecordingContextFactory(new ProcessContextFactory());
        $endpoint = $endpointResource->path();
        $broker = (new BrokerFactory(
            $database->path(),
            $endpoint,
            connector: new SqliteConnector($factory),
        ))->create();
        $run = async(static fn (): int => $broker->run());
        try {
            $this->assertCount(1, $factory->contexts);
            $process = $this->process($factory->contexts[0]);
            $this->assertTrue($process->isRunning());

            $client = Client::connect($endpoint);
            try {
                $client->send('jobs', 'factory-payload');
                $delivery = $client->receive('jobs');
                $this->assertNotNull($delivery);
                $this->assertSame('factory-payload', $delivery->body);
                $client->acknowledge($delivery->receipt);
            } finally {
                $client->close();
            }
            $this->assertTrue($process->isRunning());
        } finally {
            $broker->stop();
            $this->assertSame(0, $run->await(new TimeoutCancellation(15)));
            $endpointResource->remove();
            $database->remove();
        }
        $this->assertFalse($process->isRunning());
        $this->assertFileDoesNotExist($endpoint);
    }

    public function testBrokerCommandUsesInjectedConnectorForWorkerBackedStorage(): void
    {
        $database = new IsolatedDatabase();
        $endpointResource = new ShortUnixEndpoint('command.sock');
        $factory = new RecordingContextFactory(new ProcessContextFactory());
        $endpoint = $endpointResource->path();
        $command = new BrokerCommand(connector: new SqliteConnector($factory));
        $ready = new DeferredFuture();
        $output = new class($ready) extends BufferedOutput {
            public function __construct(private readonly DeferredFuture $ready)
            {
                parent::__construct();
            }

            protected function doWrite(string $message, bool $newline): void
            {
                parent::doWrite($message, $newline);
                if (str_contains($message, '"event":"ready"')) {
                    $this->ready->complete();
                }
            }
        };
        $run = async(static fn (): int => $command->run(new ArrayInput([
            '--database' => $database->path(),
            '--endpoint' => $endpoint,
        ], $command->getDefinition()), $output));
        try {
            $ready->getFuture()->await(new TimeoutCancellation(15));
            $this->assertCount(1, $factory->contexts);
            $process = $this->process($factory->contexts[0]);
            $this->assertTrue($process->isRunning());

            $client = Client::connect($endpoint);
            try {
                $client->send('jobs', 'command-payload');
                $delivery = $client->receive('jobs');
                $this->assertNotNull($delivery);
                $this->assertSame('command-payload', $delivery->body);
                $client->acknowledge($delivery->receipt);
            } finally {
                $client->close();
            }
            $this->assertTrue($process->isRunning());
        } finally {
            if (!$run->isComplete()) {
                posix_kill(getmypid(), \SIGTERM);
            }
            $this->assertSame(0, $run->await(new TimeoutCancellation(15)));
            $endpointResource->remove();
            $database->remove();
        }
        $this->assertFalse($process->isRunning());
        $this->assertFileDoesNotExist($endpoint);
        $this->assertStringContainsString('"event":"ready"', $output->fetch());
    }

    private function brokerStorage(Broker $broker): SqliteQueueStorage
    {
        $storage = (new \ReflectionProperty(Broker::class, 'storage'))->getValue($broker);
        $this->assertInstanceOf(SqliteQueueStorage::class, $storage);

        return $storage;
    }

    private function sqliteChangeCounter(string $path): int
    {
        $handle = fopen($path, 'rb');
        $this->assertIsResource($handle);
        try {
            $this->assertSame(0, fseek($handle, self::SQLITE_CHANGE_COUNTER_OFFSET));
            $bytes = fread($handle, self::SQLITE_CHANGE_COUNTER_BYTES);
            $this->assertIsString($bytes);
            $unpacked = unpack('Ncounter', $bytes);
            $this->assertIsArray($unpacked);

            return (int) $unpacked['counter'];
        } finally {
            fclose($handle);
        }
    }

    private function workerPragma(SqliteQueueStorage $storage, string $pragma): int
    {
        $executor = (new \ReflectionProperty($storage, 'executor'))->getValue($storage);
        $this->assertInstanceOf(OperationExecutor::class, $executor);

        return $executor->run(QueueWorkerProtocol::OPERATION_NAME, ['pragma' => $pragma], Mode::ReadOnly)->data['value'];
    }

    private function process(ProcessContext $context): Process
    {
        $process = (new \ReflectionProperty(ProcessContext::class, 'process'))->getValue($context);
        $this->assertInstanceOf(Process::class, $process);

        return $process;
    }
}
