<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Tests\Sqlite;

use Amp\DeferredFuture;
use Amp\Parallel\Context\ProcessContext;
use Amp\Parallel\Context\ProcessContextFactory;
use Amp\Process\Process;
use Amp\TimeoutCancellation;
use Fabpot\Amp\Sqlite\SqliteConnector;
use Ineersa\SqliteQueue\Broker\BrokerFactory;
use Ineersa\SqliteQueue\Client;
use Ineersa\SqliteQueue\Command\BrokerCommand;
use Ineersa\SqliteQueue\Protocol\Limits;
use Ineersa\SqliteQueue\Sqlite\QueueSql;
use Ineersa\SqliteQueue\Sqlite\SettlementResultEnum;
use Ineersa\SqliteQueue\Sqlite\SqliteQueueStorage;
use Ineersa\SqliteQueue\Sqlite\SqliteSynchronousMode;
use Ineersa\SqliteQueue\Tests\Support\IsolatedDatabase;
use Ineersa\SqliteQueue\Tests\Support\RecordingContextFactory;
use Ineersa\SqliteQueue\Tests\Support\ShortUnixEndpoint;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\BufferedOutput;

use function Amp\async;

final class SqliteQueueStorageTest extends TestCase
{
    private const int WAL_HEADER_BYTES = 32;
    private const int WAL_FRAME_HEADER_BYTES = 24;
    private const int PAGE_SIZE_BYTES = 1_024;
    private const int LEGACY_PAGE_SIZE_BYTES = 4_096;
    /** A reservation touches the metadata leaf and its ready index, never payload overflow pages. */
    private const int MAXIMUM_RESERVATION_FRAMES = 8;
    private const int FUTURE_MILLISECONDS = 4_000_000_000_000;
    private const int VISIBILITY_MILLISECONDS = 60_000;
    private const int LEGACY_HIGH_WATER_ID = 6;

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

    public function testReservingLargePayloadWritesOnlyMetadataPages(): void
    {
        $database = new IsolatedDatabase();
        try {
            $storage = SqliteQueueStorage::open($database->path());
            try {
                $body = random_bytes(Limits::MAX_PAYLOAD - 64);
                $this->truncateWal($database);
                $id = $storage->insert('jobs', $body, 'headers', 0);
                $payloadPages = intdiv(\strlen($body), self::PAGE_SIZE_BYTES);
                $this->assertGreaterThan($payloadPages, $this->walFrames($database), 'Insert must write the payload once.');

                $this->truncateWal($database);
                $claimed = $storage->claim('jobs', 'owner', 'epoch', 'token', self::VISIBILITY_MILLISECONDS);
                $this->assertNotNull($claimed);
                $this->assertSame($id, $claimed['id']);
                $this->assertSame($body, $claimed['body']);
                $this->assertLessThanOrEqual(self::MAXIMUM_RESERVATION_FRAMES, $this->walFrames($database));

                $this->truncateWal($database);
                $this->assertIsInt($storage->keepalive($id, 'token', 'owner', 'epoch', self::VISIBILITY_MILLISECONDS, 0));
                $this->assertLessThanOrEqual(self::MAXIMUM_RESERVATION_FRAMES, $this->walFrames($database));

                $this->assertSame(SettlementResultEnum::Settled, $storage->settle($id, 'token', 'owner', 'epoch'));
            } finally {
                $storage->close();
            }
            $observer = new \SQLite3($database->path());
            try {
                $this->assertSame(0, $observer->querySingle('SELECT count(*) FROM queue_messages'));
                $this->assertSame(0, $observer->querySingle('SELECT count(*) FROM queue_payloads'));
            } finally {
                $observer->close();
            }
        } finally {
            $database->remove();
        }
    }

    public function testDirectOpenUpgradesLegacySchemaOncePreservingMessagesAndSequence(): void
    {
        $database = new IsolatedDatabase();
        $fresh = new IsolatedDatabase();
        try {
            $legacy = $this->seedLegacy($database);
            SqliteQueueStorage::open($fresh->path())->close();
            $storage = SqliteQueueStorage::open($database->path());
            try {
                $this->assertSame($this->schema($fresh), $this->schema($database));
                $this->assertSame($legacy, $this->messages($database));
                $this->assertSame(self::LEGACY_HIGH_WATER_ID, $this->scalar($database, "SELECT seq FROM sqlite_sequence WHERE name = 'queue_messages'"));
                $this->assertSame(self::LEGACY_PAGE_SIZE_BYTES, $this->scalar($database, 'PRAGMA page_size'), 'Direct opens never rebuild the file.');
                $claimed = $storage->claim('jobs', 'owner', 'epoch', 'token', self::VISIBILITY_MILLISECONDS);
                $this->assertNotNull($claimed);
                $this->assertSame([1, $legacy[0]['body'], $legacy[0]['headers']], [$claimed['id'], $claimed['body'], $claimed['headers']]);
                $this->assertNull($storage->claim('jobs', 'owner', 'epoch', 'token-2', self::VISIBILITY_MILLISECONDS), 'Delayed and reserved legacy rows stay unavailable.');
                $this->assertSame(self::LEGACY_HIGH_WATER_ID + 1, $storage->insert('jobs', 'after-upgrade', '', 0));
            } finally {
                $storage->close();
            }
            $upgraded = $this->messages($database);
            $storage = SqliteQueueStorage::open($database->path());
            $storage->close();
            $this->assertSame($upgraded, $this->messages($database), 'Reopening an upgraded queue changes nothing.');
            $this->assertSame($this->schema($fresh), $this->schema($database));
        } finally {
            $database->remove();
            $fresh->remove();
        }
    }

    public function testBrokerStartupUpgradesLegacySchemaBeforePageSizeRebuild(): void
    {
        $database = new IsolatedDatabase();
        $fresh = new IsolatedDatabase();
        try {
            $legacy = $this->seedLegacy($database);
            $this->assertSame(self::LEGACY_PAGE_SIZE_BYTES, $this->scalar($database, 'PRAGMA page_size'));
            SqliteQueueStorage::open($fresh->path())->close();
            $broker = (new BrokerFactory($database->path(), $database->path('broker.sock')))->create();
            $this->assertSame(0, $broker->run(static fn () => $broker->stop()));
            $this->assertSame(self::PAGE_SIZE_BYTES, $this->scalar($database, 'PRAGMA page_size'));
            $this->assertSame('ok', $this->scalar($database, 'PRAGMA integrity_check'));
            $this->assertSame($this->schema($fresh), $this->schema($database));
            $this->assertSame($legacy, $this->messages($database));
            $this->assertSame(self::LEGACY_HIGH_WATER_ID, $this->scalar($database, "SELECT seq FROM sqlite_sequence WHERE name = 'queue_messages'"));
        } finally {
            $database->remove();
            $fresh->remove();
        }
    }

    /** @return iterable<string, array{string, string}> */
    public static function rejectedSchemas(): iterable
    {
        yield 'unknown table shape' => ['ALTER TABLE queue_messages ADD COLUMN note TEXT', 'Existing queue_messages table has an unsupported schema.'];
        yield 'unexpected legacy object' => ['CREATE VIEW queue_view AS SELECT id FROM queue_messages', 'Legacy queue database contains unexpected schema objects.'];
        yield 'failed row copy' => ['PRAGMA ignore_check_constraints = ON; UPDATE queue_messages SET available_at = -1 WHERE id = 4', 'CHECK constraint failed'];
    }

    #[DataProvider('rejectedSchemas')]
    public function testUnsupportedOrFailedUpgradeLeavesDatabaseUnchanged(string $change, string $message): void
    {
        $database = new IsolatedDatabase();
        try {
            $this->seedLegacy($database);
            $db = new \SQLite3($database->path());
            try {
                $db->exec($change);
            } finally {
                $db->close();
            }
            $schema = $this->schema($database);
            $rows = $this->scalar($database, 'SELECT group_concat(id || hex(body) || hex(headers) || available_at, \',\') FROM queue_messages');
            try {
                SqliteQueueStorage::open($database->path())->close();
                $this->fail('Unsupported or failed upgrades must not open the queue.');
            } catch (\Throwable $error) {
                $this->assertStringContainsString($message, $error->getMessage());
            }
            $this->assertSame($schema, $this->schema($database));
            $this->assertSame($rows, $this->scalar($database, 'SELECT group_concat(id || hex(body) || hex(headers) || available_at, \',\') FROM queue_messages'));
        } finally {
            $database->remove();
        }
    }

    /**
     * Single-table schema as released before payloads moved out, with pending, delayed and reserved rows.
     * Rows 5 and 6 are deleted so the sequence high-water mark exceeds the largest remaining identity.
     *
     * @return list<array<string, mixed>>
     */
    private function seedLegacy(IsolatedDatabase $database): array
    {
        $db = new \SQLite3($database->path());
        $db->enableExceptions(true);
        try {
            $db->exec('PRAGMA journal_mode = WAL');
            $db->exec(QueueSql::LEGACY_TABLE_SQL);
            $db->exec('CREATE INDEX queue_messages_order ON queue_messages (queue, id)');
            $db->exec('CREATE INDEX queue_messages_ready ON queue_messages (queue, max(available_at, coalesce(reserved_until, available_at)))');
            $insert = $db->prepare('INSERT INTO queue_messages (queue, body, headers, available_at, reserved_until, reservation_token, owner_id, broker_epoch) VALUES (?, ?, ?, ?, ?, ?, ?, ?)');
            $rows = [
                ['jobs', "\x00binary\xff".random_bytes(3_000), "{\"h\":\"\x00\"}", 0, null, null, null, null],
                ['jobs', 'delayed', '', self::FUTURE_MILLISECONDS, null, null, null, null],
                ['jobs', 'reserved', 'h', 0, self::FUTURE_MILLISECONDS, 'old-token', 'old-owner', 'old-epoch'],
                ['other', random_bytes(20_000), '', 0, null, null, null, null],
                ['jobs', 'deleted-5', '', 0, null, null, null, null],
                ['jobs', 'deleted-6', '', 0, null, null, null, null],
            ];
            foreach ($rows as $row) {
                foreach ($row as $index => $value) {
                    $insert->bindValue($index + 1, $value, match (true) {
                        1 === $index || 2 === $index => \SQLITE3_BLOB,
                        null === $value => \SQLITE3_NULL,
                        \is_int($value) => \SQLITE3_INTEGER,
                        default => \SQLITE3_TEXT,
                    });
                }
                $insert->execute();
                $insert->reset();
            }
            $insert->close();
            $db->exec('DELETE FROM queue_messages WHERE id > 4');
        } finally {
            $db->close();
        }
        chmod($database->path(), 0o600);

        return $this->messages($database);
    }

    /** @return list<array<string, mixed>> Metadata and payload of every message, whichever schema holds them. */
    private function messages(IsolatedDatabase $database): array
    {
        $db = new \SQLite3($database->path());
        try {
            $split = 1 === $db->querySingle("SELECT count(*) FROM sqlite_master WHERE name = 'queue_payloads'");
            $result = $db->query($split
                ? 'SELECT m.id, m.queue, p.body, p.headers, m.available_at, m.reserved_until, m.reservation_token, m.owner_id, m.broker_epoch FROM queue_messages m LEFT JOIN queue_payloads p ON p.id = m.id ORDER BY m.id'
                : 'SELECT id, queue, body, headers, available_at, reserved_until, reservation_token, owner_id, broker_epoch FROM queue_messages ORDER BY id');
            $rows = [];
            while (false !== ($row = $result->fetchArray(\SQLITE3_ASSOC))) {
                $rows[] = $row;
            }
            $result->finalize();
            if ($split) {
                $this->assertSame(\count($rows), $db->querySingle('SELECT count(*) FROM queue_payloads'), 'Every payload belongs to one message.');
            }

            return $rows;
        } finally {
            $db->close();
        }
    }

    /** @return list<array<string, mixed>> */
    private function schema(IsolatedDatabase $database): array
    {
        $db = new \SQLite3($database->path());
        try {
            $result = $db->query('SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY name');
            $objects = [];
            while (false !== ($row = $result->fetchArray(\SQLITE3_ASSOC))) {
                $objects[] = $row;
            }
            $result->finalize();

            return $objects;
        } finally {
            $db->close();
        }
    }

    private function scalar(IsolatedDatabase $database, string $sql): mixed
    {
        $db = new \SQLite3($database->path());
        try {
            return $db->querySingle($sql);
        } finally {
            $db->close();
        }
    }

    /** Starts the next measurement from an empty WAL, so frame counts never include earlier commits or a reset. */
    private function truncateWal(IsolatedDatabase $database): void
    {
        $this->assertSame(0, $this->scalar($database, 'PRAGMA wal_checkpoint(TRUNCATE)'));
        clearstatcache(true, $database->path().'-wal');
        $this->assertSame(0, filesize($database->path().'-wal'));
    }

    private function walFrames(IsolatedDatabase $database): int
    {
        clearstatcache(true, $database->path().'-wal');

        return intdiv(filesize($database->path().'-wal') - self::WAL_HEADER_BYTES, self::PAGE_SIZE_BYTES + self::WAL_FRAME_HEADER_BYTES);
    }

    private function process(ProcessContext $context): Process
    {
        $process = (new \ReflectionProperty(ProcessContext::class, 'process'))->getValue($context);
        $this->assertInstanceOf(Process::class, $process);

        return $process;
    }
}
