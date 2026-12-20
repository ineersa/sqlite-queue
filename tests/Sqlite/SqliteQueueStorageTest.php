<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Tests\Sqlite;

use Amp\DeferredFuture;
use Amp\Parallel\Context\ProcessContext;
use Amp\Parallel\Context\ProcessContextFactory;
use Amp\Process\Process;
use Amp\TimeoutCancellation;
use Fabpot\Amp\Sqlite\SqliteConfig;
use Fabpot\Amp\Sqlite\SqliteConnector;
use Fabpot\Amp\Sqlite\SqliteJournalMode;
use Fabpot\Amp\Sqlite\SqliteTransactionMode;
use Fabpot\Amp\Sqlite\SqliteWorkerOperationConnection;
use Ineersa\SqliteQueue\Broker\BrokerFactory;
use Ineersa\SqliteQueue\Client;
use Ineersa\SqliteQueue\Command\BrokerCommand;
use Ineersa\SqliteQueue\Protocol\Limits;
use Ineersa\SqliteQueue\Sqlite\QueueSql;
use Ineersa\SqliteQueue\Sqlite\QueueWorkerOperation;
use Ineersa\SqliteQueue\Sqlite\QueueWorkerProtocol;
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

    /** @return iterable<string, array{list<string>}> */
    public static function legacyIndexes(): iterable
    {
        yield 'released layout' => [['queue_messages_order', 'queue_messages_ready']];
        yield 'layout predating the ready index' => [['queue_messages_order']];
    }

    /** @param list<string> $indexes */
    #[DataProvider('legacyIndexes')]
    public function testDirectOpenUpgradesLegacySchemaOncePreservingMessagesAndSequence(array $indexes): void
    {
        $database = new IsolatedDatabase();
        $fresh = new IsolatedDatabase();
        try {
            $legacy = $this->seedLegacy($database, $indexes);
            $this->assertSame(implode(',', $indexes), $this->scalar($database, "SELECT group_concat(name) FROM (SELECT name FROM sqlite_master WHERE type = 'index' ORDER BY name)"));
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
            $legacy = $this->seedLegacy($database, ['queue_messages_order', 'queue_messages_ready']);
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

    /** @return iterable<string, array{bool, string, string}> */
    public static function rejectedSchemas(): iterable
    {
        $unsupported = 'Existing queue schema is incomplete or unsupported.';
        $unexpected = 'Legacy queue database contains unexpected schema objects.';
        yield 'unknown legacy table shape' => [true, 'ALTER TABLE queue_messages ADD COLUMN note TEXT', $unsupported];
        yield 'unexpected legacy view' => [true, 'CREATE VIEW queue_view AS SELECT id FROM queue_messages', $unexpected];
        yield 'legacy trigger sharing the ready index name' => [true, 'CREATE TRIGGER queue_messages_ready AFTER INSERT ON queue_messages BEGIN SELECT 1; END', $unexpected];
        yield 'legacy trigger replacing the ready index' => [true, 'DROP INDEX queue_messages_ready; CREATE TRIGGER queue_messages_ready AFTER INSERT ON queue_messages BEGIN SELECT 1; END', $unexpected];
        yield 'legacy index with another definition' => [true, 'DROP INDEX queue_messages_order; CREATE INDEX queue_messages_order ON queue_messages (queue)', $unexpected];
        yield 'legacy table beside a payload table' => [true, 'CREATE TABLE queue_payloads (id INTEGER PRIMARY KEY, body BLOB, headers BLOB)', $unexpected];
        yield 'failed legacy row copy' => [true, 'PRAGMA ignore_check_constraints = ON; UPDATE queue_messages SET available_at = -1 WHERE id = 4', 'CHECK constraint failed'];
        yield 'payload identity without uniqueness' => [false, 'DROP TABLE queue_payloads; CREATE TABLE queue_payloads (id INTEGER NOT NULL, body BLOB NOT NULL, headers BLOB NOT NULL)', $unsupported];
        yield 'missing payload table' => [false, 'DROP TABLE queue_payloads', $unsupported];
        yield 'missing metadata table' => [false, 'DROP TABLE queue_messages', $unsupported];
        yield 'missing ready index' => [false, 'DROP INDEX queue_messages_ready', $unsupported];
        yield 'ready index with another definition' => [false, 'DROP INDEX queue_messages_ready; CREATE INDEX queue_messages_ready ON queue_messages (queue, available_at)', $unsupported];
        yield 'payload view in place of the table' => [false, 'DROP TABLE queue_payloads; CREATE VIEW queue_payloads AS SELECT id, NULL AS body, NULL AS headers FROM queue_messages', $unsupported];
        $triggers = 'Queue tables have unsupported triggers.';
        yield 'trigger deleting stored payloads' => [false, 'CREATE TRIGGER lose_payload AFTER INSERT ON queue_payloads BEGIN DELETE FROM queue_payloads WHERE id = NEW.id; END', $triggers];
        yield 'trigger rewriting stored payloads' => [false, "CREATE TRIGGER rewrite_payload AFTER INSERT ON queue_payloads BEGIN UPDATE queue_payloads SET body = x'00' WHERE id = NEW.id; END", $triggers];
        yield 'trigger attached through a mixed-case table name' => [false, 'CREATE TRIGGER lose_message AFTER INSERT ON Queue_Messages BEGIN DELETE FROM queue_messages WHERE id = NEW.id; END', $triggers];
        $foreignKeys = 'Foreign keys with mutating actions reference queue tables.';
        $loseOthers = '; CREATE TRIGGER lose_other_payloads AFTER %s ON child BEGIN DELETE FROM queue_payloads WHERE id <> OLD.message_id; END';
        yield 'cascading child whose trigger deletes other payloads' => [false, 'CREATE TABLE child (message_id INTEGER REFERENCES queue_messages (id) ON DELETE CASCADE)'.\sprintf($loseOthers, 'DELETE'), $foreignKeys];
        yield 'child set to null on delete' => [false, 'CREATE TABLE child (message_id INTEGER REFERENCES queue_messages (id) ON DELETE SET NULL)'.\sprintf($loseOthers, 'UPDATE'), $foreignKeys];
        yield 'child set to default on delete' => [false, 'CREATE TABLE child (message_id INTEGER DEFAULT 0 REFERENCES queue_messages (id) ON DELETE SET DEFAULT)'.\sprintf($loseOthers, 'UPDATE'), $foreignKeys];
        yield 'cascading child of a mixed-case payload table' => [false, 'CREATE TABLE "odd ""child" (message_id INTEGER REFERENCES Queue_Payloads ON DELETE CASCADE)', $foreignKeys];
        yield 'child following reservation updates' => [false, 'CREATE UNIQUE INDEX unique_token ON queue_messages (reservation_token); CREATE TABLE child (token TEXT REFERENCES queue_messages (reservation_token) ON UPDATE CASCADE)', $foreignKeys];
        yield 'cascading child without queue tables' => [false, 'DROP TABLE queue_messages; DROP TABLE queue_payloads; CREATE TABLE child (message_id INTEGER REFERENCES queue_messages (id) ON DELETE CASCADE)', $foreignKeys];
    }

    #[DataProvider('rejectedSchemas')]
    public function testUnsupportedIncompleteOrFailedSchemaLeavesDatabaseUnchanged(bool $legacy, string $change, string $message): void
    {
        $database = new IsolatedDatabase();
        try {
            if ($legacy) {
                $this->seedLegacy($database, ['queue_messages_order', 'queue_messages_ready']);
            } else {
                $storage = SqliteQueueStorage::open($database->path());
                try {
                    $storage->insert('jobs', 'stored', 'h', 0);
                } finally {
                    $storage->close();
                }
            }
            $db = new \SQLite3($database->path());
            $db->enableExceptions(true);
            try {
                $db->exec($change);
            } finally {
                $db->close();
            }
            $schema = $this->schema($database);
            $snapshot = fn (): array => array_map(
                fn (string $table, string $columns): mixed => 'table' === $this->scalar($database, "SELECT type FROM sqlite_master WHERE name = '$table'")
                    ? $this->scalar($database, "SELECT group_concat($columns, ',') FROM $table")
                    : null,
                ['queue_messages', 'queue_payloads'],
                [$legacy ? 'id || hex(body) || hex(headers) || available_at' : 'id || available_at', 'id || hex(body) || hex(headers)'],
            );
            $rows = $snapshot();
            foreach ($this->openers($database) as $open) {
                try {
                    $open()->close();
                    $this->fail('Unsupported, incomplete or failed schema initialization must not open the queue.');
                } catch (\Throwable $error) {
                    $this->assertStringContainsString($message, $error->getMessage());
                }
                $this->assertSame($schema, $this->schema($database));
                $this->assertSame($rows, $snapshot());
            }
        } finally {
            $database->remove();
        }
    }

    /** @return iterable<string, array{list<string>}> */
    public static function shadowingTemporaryObjects(): iterable
    {
        yield 'temp queue_messages' => [['CREATE TEMP TABLE queue_messages (id INTEGER PRIMARY KEY)']];
        yield 'temp queue_payloads' => [['CREATE TEMP TABLE queue_payloads (id INTEGER PRIMARY KEY, body BLOB, headers BLOB)']];
        yield 'temp queue_messages_order' => [['CREATE TEMP TABLE shadow_rows (value INTEGER)', 'CREATE INDEX temp.queue_messages_order ON shadow_rows (value)']];
        yield 'temp queue_messages_ready' => [['CREATE TEMP TABLE shadow_rows (value INTEGER)', 'CREATE INDEX temp.queue_messages_ready ON shadow_rows (value)']];
        yield 'temp trigger on persistent table' => [['CREATE TEMP TRIGGER shadow_insert BEFORE INSERT ON main.queue_messages BEGIN SELECT RAISE(IGNORE); END']];
        yield 'mixed-case temp Queue_Messages' => [['CREATE TEMP TABLE Queue_Messages (id INTEGER PRIMARY KEY)']];
        yield 'mixed-case temp Queue_Payloads' => [['CREATE TEMP TABLE Queue_Payloads (id INTEGER PRIMARY KEY, body BLOB, headers BLOB)']];
        yield 'mixed-case temp Queue_Messages_Order' => [['CREATE TEMP TABLE shadow_rows (value INTEGER)', 'CREATE INDEX temp.Queue_Messages_Order ON shadow_rows (value)']];
        yield 'mixed-case temp Queue_Messages_Ready' => [['CREATE TEMP TABLE shadow_rows (value INTEGER)', 'CREATE INDEX temp.Queue_Messages_Ready ON shadow_rows (value)']];
        yield 'temp trigger attached through a mixed-case name' => [['CREATE TEMP TRIGGER shadow_insert BEFORE INSERT ON main.Queue_Messages BEGIN SELECT RAISE(IGNORE); END']];
    }

    /** @param list<string> $statements */
    #[DataProvider('shadowingTemporaryObjects')]
    public function testTemporaryObjectsShadowingQueueStorageAreRejectedBeforeUpgrade(array $statements): void
    {
        $database = new IsolatedDatabase();
        $fresh = new IsolatedDatabase();
        try {
            $legacy = $this->seedLegacy($database, ['queue_messages_order', 'queue_messages_ready']);
            $schema = $this->schema($database);
            // Applications may override NOCASE on their connection; SQLite still resolves identifiers case-insensitively.
            foreach ([[], ['NOCASE' => 'strcmp']] as $collations) {
                $connection = $this->connect($database, $collations);
                foreach ($statements as $statement) {
                    $connection->query($statement)->close();
                }
                try {
                    SqliteQueueStorage::fromConnection($connection, SqliteSynchronousMode::Normal)->close();
                    $this->fail('Temporary objects shadowing queue storage must not open the queue.');
                } catch (\RuntimeException $error) {
                    $this->assertSame('Connection has temporary schema objects that shadow queue storage.', $error->getMessage());
                }
                $this->assertSame($schema, $this->schema($database), 'Rejection happens before any mutation.');
                $this->assertSame($legacy, $this->messages($database));
            }

            SqliteQueueStorage::open($fresh->path())->close();
            SqliteQueueStorage::open($database->path())->close();
            $this->assertSame($this->schema($fresh), $this->schema($database));
            $this->assertSame($legacy, $this->messages($database), 'A clean reopen upgrades with every payload preserved.');
        } finally {
            $database->remove();
            $fresh->remove();
        }
    }

    /** @return iterable<string, array{string, string}> Schema and the mixed-case object's table. */
    public static function mixedCaseLayouts(): iterable
    {
        yield 'payload table' => ["CREATE TABLE Queue_Payloads (id INTEGER, body BLOB, headers BLOB); INSERT INTO Queue_Payloads VALUES (1, x'00ff', x'01')", 'Queue_Payloads'];
        yield 'legacy message table' => [str_replace('CREATE TABLE queue_messages', 'CREATE TABLE Queue_Messages', QueueSql::LEGACY_TABLE_SQL)."; INSERT INTO Queue_Messages (queue, body, headers, available_at) VALUES ('jobs', x'00ff', x'01', 0)", 'Queue_Messages'];
        yield 'index on an unrelated table' => ["CREATE TABLE application_rows (id INTEGER, body BLOB, headers BLOB); CREATE INDEX Queue_Messages_Ready ON application_rows (id); INSERT INTO application_rows VALUES (1, x'00ff', x'01')", 'application_rows'];
    }

    #[DataProvider('mixedCaseLayouts')]
    public function testMixedCaseQueueNamesAreRejectedWithoutMutation(string $sql, string $table): void
    {
        $database = new IsolatedDatabase();
        try {
            $db = new \SQLite3($database->path());
            $db->enableExceptions(true);
            try {
                $db->exec($sql);
            } finally {
                $db->close();
            }
            $schema = $this->schema($database);
            foreach ($this->openers($database) as $open) {
                $message = 'opened';
                try {
                    $open()->close();
                } catch (\RuntimeException $error) {
                    $message = $error->getMessage();
                }
                $this->assertSame('Existing queue schema is incomplete or unsupported.', $message);
                $this->assertSame($schema, $this->schema($database));
                $this->assertSame('1:00FF:01', $this->scalar($database, "SELECT group_concat(id || ':' || hex(body) || ':' || hex(headers)) FROM $table"));
            }
        } finally {
            $database->remove();
        }
    }

    public function testUnrelatedObjectsAndNonMutatingForeignKeysRemainAllowed(): void
    {
        $database = new IsolatedDatabase();
        try {
            SqliteQueueStorage::open($database->path())->close();
            $db = new \SQLite3($database->path());
            $db->enableExceptions(true);
            try {
                $db->exec('CREATE TABLE application_rows (id INTEGER); CREATE VIEW application_view AS SELECT id FROM application_rows; CREATE TRIGGER application_trigger AFTER INSERT ON application_rows BEGIN SELECT 1; END');
                $db->exec('CREATE TABLE application_parents (id INTEGER PRIMARY KEY); CREATE TABLE application_children (parent_id INTEGER REFERENCES application_parents (id) ON DELETE CASCADE ON UPDATE CASCADE)');
                // Neither restricting actions nor updates of the never-updated message id can change rows through queue statements.
                $db->exec('CREATE TABLE message_notes (message_id INTEGER REFERENCES queue_messages (id), payload_id INTEGER REFERENCES queue_payloads ON DELETE RESTRICT, renamed_id INTEGER REFERENCES Queue_Messages (ID) ON UPDATE CASCADE)');
            } finally {
                $db->close();
            }
            $schema = $this->schema($database);
            foreach ($this->openers($database) as $open) {
                $storage = $open();
                try {
                    $id = $storage->insert('jobs', 'stored', 'h', 0);
                    $this->assertSame('stored', $this->messages($database)[0]['body']);
                    $this->assertNotNull($storage->claim('jobs', 'owner', 'epoch', 'token', self::VISIBILITY_MILLISECONDS));
                    $this->assertSame(SettlementResultEnum::Settled, $storage->settle($id, 'token', 'owner', 'epoch'));
                } finally {
                    $storage->close();
                }
                $this->assertSame([], $this->messages($database));
                $this->assertSame($schema, $this->schema($database));
            }
        } finally {
            $database->remove();
        }
    }

    public function testSettlementWithIgnoredPayloadDeleteRollsBack(): void
    {
        $database = new IsolatedDatabase();
        try {
            $storage = SqliteQueueStorage::open($database->path());
            try {
                $id = $storage->insert('jobs', "\x00body\xff", "\x00headers", 0);
                $this->assertNotNull($storage->claim('jobs', 'owner', 'epoch', 'token', self::VISIBILITY_MILLISECONDS));
                $reserved = $this->messages($database);
                $this->assertSame('token', $reserved[0]['reservation_token']);
                $db = new \SQLite3($database->path());
                $db->enableExceptions(true);
                try {
                    $db->exec('CREATE TRIGGER ignore_delete BEFORE DELETE ON queue_payloads BEGIN SELECT RAISE(IGNORE); END');
                } finally {
                    $db->close();
                }
                $message = 'settled';
                try {
                    $storage->settle($id, 'token', 'owner', 'epoch');
                } catch (\Throwable $error) {
                    $message = $error->getMessage();
                }
                $this->assertStringContainsString('Settlement did not delete exactly one message payload.', $message);
            } finally {
                $storage->close();
            }
            $this->assertSame($reserved, $this->messages($database), 'Metadata, reservation and bytes survive the rollback.');
        } finally {
            $database->remove();
        }
    }

    /** @return iterable<string, array{string, string}> */
    public static function ignoredInserts(): iterable
    {
        yield 'metadata row' => ['queue_messages', 'Insert did not store exactly one message.'];
        yield 'payload row' => ['queue_payloads', 'Insert did not store exactly one message payload.'];
    }

    #[DataProvider('ignoredInserts')]
    public function testInsertSilentlyIgnoredByTriggerRollsBack(string $table, string $message): void
    {
        $database = new IsolatedDatabase();
        try {
            $storage = SqliteQueueStorage::open($database->path());
            try {
                // A settled earlier message leaves last_insert_rowid and a free payload identity behind on the worker connection.
                $id = $storage->insert('jobs', 'earlier', '', 0);
                $this->assertNotNull($storage->claim('jobs', 'owner', 'epoch', 'token', self::VISIBILITY_MILLISECONDS));
                $this->assertSame(SettlementResultEnum::Settled, $storage->settle($id, 'token', 'owner', 'epoch'));
                $db = new \SQLite3($database->path());
                $db->enableExceptions(true);
                try {
                    $db->exec("CREATE TRIGGER ignore_insert BEFORE INSERT ON $table BEGIN SELECT RAISE(IGNORE); END");
                } finally {
                    $db->close();
                }
                try {
                    $storage->insert('jobs', 'lost', '', 0);
                    $this->fail('An insert that stored no row must not be confirmed.');
                } catch (\Throwable $error) {
                    $this->assertStringContainsString($message, $error->getMessage());
                }
            } finally {
                $storage->close();
            }
            $this->assertSame(0, $this->scalar($database, 'SELECT count(*) FROM queue_messages'));
            $this->assertSame(0, $this->scalar($database, 'SELECT count(*) FROM queue_payloads'));
        } finally {
            $database->remove();
        }
    }

    /**
     * Single-table schema as released before payloads moved out, with pending, delayed and reserved rows.
     * Rows 5 and 6 are deleted so the sequence high-water mark exceeds the largest remaining identity.
     *
     * @param list<string> $indexes
     *
     * @return list<array<string, mixed>>
     */
    private function seedLegacy(IsolatedDatabase $database, array $indexes): array
    {
        $db = new \SQLite3($database->path());
        $db->enableExceptions(true);
        try {
            $db->exec('PRAGMA journal_mode = WAL');
            $db->exec(QueueSql::LEGACY_TABLE_SQL);
            // The released index definitions are unchanged, so their exact text comes from the current schema.
            foreach (explode(';', QueueSql::SCHEMA_SQL) as $statement) {
                if (1 === preg_match('/^CREATE INDEX IF NOT EXISTS (\w+) /', trim($statement), $match) && \in_array($match[1], $indexes, true)) {
                    $db->exec(str_replace(' IF NOT EXISTS', '', $statement));
                }
            }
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

    /** @return list<\Closure(): SqliteQueueStorage> Standard open, and a transferred connection whose NOCASE is case-sensitive. */
    private function openers(IsolatedDatabase $database): array
    {
        return [
            static fn (): SqliteQueueStorage => SqliteQueueStorage::open($database->path()),
            fn (): SqliteQueueStorage => SqliteQueueStorage::fromConnection($this->connect($database, ['NOCASE' => 'strcmp']), SqliteSynchronousMode::Normal),
        ];
    }

    /** @param array<string, callable-string> $collations */
    private function connect(IsolatedDatabase $database, array $collations): SqliteWorkerOperationConnection
    {
        $config = new SqliteConfig($database->path());
        foreach ($collations as $name => $callback) {
            $config = $config->withCollation($name, $callback);
        }

        return (new SqliteConnector())->connect($config
            ->withJournalMode(SqliteJournalMode::Wal)
            ->withTransactionMode(SqliteTransactionMode::Immediate)
            ->withWorkerOperations([QueueWorkerProtocol::OPERATION_NAME => QueueWorkerOperation::class]));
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
