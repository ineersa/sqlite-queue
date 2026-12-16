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
use Ineersa\SqliteQueue\Broker\BrokerFactory;
use Ineersa\SqliteQueue\Client;
use Ineersa\SqliteQueue\Command\BrokerCommand;
use Ineersa\SqliteQueue\Sqlite\MaintenanceOutcomeEnum;
use Ineersa\SqliteQueue\Sqlite\QueueSql;
use Ineersa\SqliteQueue\Sqlite\QueueWorkerOperation;
use Ineersa\SqliteQueue\Sqlite\QueueWorkerProtocol;
use Ineersa\SqliteQueue\Sqlite\SqliteQueueStorage;
use Ineersa\SqliteQueue\Sqlite\SqliteSynchronousMode;
use Ineersa\SqliteQueue\Tests\Support\ConfigurationWorkerOperation;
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
    private const int LEGACY_DATABASE_PAGE_SIZE_BYTES = 4_096;
    private const int SECURE_DELETE_FAST_MODE = 2;
    private const int NEW_DATABASE_WAL_AUTOCHECKPOINT_PAGES = 4_000;
    private const int LEGACY_DATABASE_WAL_AUTOCHECKPOINT_PAGES = 1_000;
    private const int CALLER_WAL_AUTOCHECKPOINT_PAGES = 777;
    private const int MAINTENANCE_PAYLOAD_BYTES = 2_097_152;
    private const int PENDING_AVAILABLE_AT_MILLISECONDS = 4_000_000_000_000;
    private const int VISIBILITY_TIMEOUT_MILLISECONDS = 5_000;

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

    public function testOpenPreservesLegacyDatabasePageSizeAlignsCheckpointAndMaintainsCleanly(): void
    {
        $database = new IsolatedDatabase();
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

            $operational = SqliteQueueStorage::open($database->path());
            try {
                $this->assertSame(self::LEGACY_DATABASE_WAL_AUTOCHECKPOINT_PAGES, $operational->configuration()['wal_autocheckpoint']);
                $id = $operational->insert('jobs', 'after-reopen', '', 0);
                $claimed = $operational->claim('jobs', 'owner', 'epoch', 'token', self::VISIBILITY_TIMEOUT_MILLISECONDS);
                $this->assertNotNull($claimed);
                $this->assertSame($id, $claimed['id']);
                $this->assertSame('after-reopen', $claimed['body']);
                $operational->settle($id, 'token', 'owner', 'epoch');
                $cancellation = new DeferredCancellation();
                $maintenance = $operational->maintain($cancellation->getCancellation());
                $this->assertSame(MaintenanceOutcomeEnum::Completed, $maintenance->outcome, $maintenance->error ?? 'No SQLite error');
            } finally {
                $operational->close();
            }

            $check = new \SQLite3($database->path());
            try {
                $this->assertSame(self::LEGACY_DATABASE_PAGE_SIZE_BYTES, $check->querySingle('PRAGMA page_size'));
                $this->assertSame(1, $check->querySingle("SELECT count(*) FROM queue_messages WHERE queue = 'pending'"));
                $this->assertSame('ok', $check->querySingle('PRAGMA integrity_check'));
            } finally {
                $check->close();
            }
        } finally {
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
