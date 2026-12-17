<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Tests\Broker;

use Amp\ByteStream\BufferedReader;
use Amp\DeferredCancellation;
use Amp\DeferredFuture;
use Amp\TimeoutCancellation;
use Fabpot\Amp\Sqlite\SqliteConfig;
use Fabpot\Amp\Sqlite\SqliteConnector;
use Fabpot\Amp\Sqlite\SqliteJournalMode;
use Ineersa\SqliteQueue\Broker\Broker;
use Ineersa\SqliteQueue\Broker\BrokerFactory;
use Ineersa\SqliteQueue\Broker\BrokerLifetimeLocks;
use Ineersa\SqliteQueue\Client;
use Ineersa\SqliteQueue\Sqlite\MaintenanceOutcomeEnum;
use Ineersa\SqliteQueue\Sqlite\QueueSql;
use Ineersa\SqliteQueue\Sqlite\QueueStorageOperation;
use Ineersa\SqliteQueue\Sqlite\QueueWorkerOperation;
use Ineersa\SqliteQueue\Sqlite\QueueWorkerProtocol;
use Ineersa\SqliteQueue\Sqlite\SqliteQueueStorage;
use Ineersa\SqliteQueue\Sqlite\SqliteSynchronousMode;
use Ineersa\SqliteQueue\Tests\Support\DeadlineQueueWorkerOperation;
use Ineersa\SqliteQueue\Tests\Support\IsolatedDatabase;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Revolt\EventLoop;
use Revolt\EventLoop\Internal\TimerCallback;

use function Amp\async;
use function Amp\Socket\listen;

final class ShutdownMaintenanceTest extends TestCase
{
    private const int LARGE_PAYLOAD_BYTES = 2_097_152;
    private const int SMALL_PAYLOAD_BYTES = 65_536;
    private const int MINIMUM_RECLAIMABLE_BYTES = 1_048_576;
    private const int FREE_PAGE_RATIO_DENOMINATOR = 4;
    private const int PENDING_AVAILABLE_AT_MILLISECONDS = 4_000_000_000_000;
    private const int VISIBILITY_MILLISECONDS = 60_000;
    private const int WAIT_TIMEOUT_MILLISECONDS = 30_000;
    private const int SAFETY_SECONDS = 10;

    public static function remainingMessages(): iterable
    {
        yield 'empty' => [0];
        yield 'pending' => [7];
    }

    #[DataProvider('remainingMessages')]
    public function testLegacyDatabaseIsReclaimedWithoutChangingPendingMessages(int $remaining): void
    {
        $fixture = new IsolatedDatabase();
        try {
            $before = $this->seed($fixture, self::LARGE_PAYLOAD_BYTES, $remaining);
            $broker = (new BrokerFactory($fixture->path(), $fixture->path('broker.sock')))->create();
            $this->assertSame(0, $broker->run(static fn () => $broker->stop()));
            $this->assertSame(MaintenanceOutcomeEnum::Completed, $broker->maintenanceResult()->outcome, $broker->maintenanceResult()->error ?? 'No SQLite error');
            $this->assertWalEmpty($fixture);
            $db = new \SQLite3($fixture->path());
            try {
                $this->assertSame(0, $db->querySingle('PRAGMA auto_vacuum'), 'Legacy NONE databases need no migration.');
                $this->assertSame(0, $db->querySingle('PRAGMA freelist_count'));
                $this->assertLessThan($before, filesize($fixture->path()));
                $this->assertSame($remaining, $db->querySingle('SELECT count(*) FROM queue_messages'));
                $rows = $db->query('SELECT id, body, headers, available_at FROM queue_messages ORDER BY id');
                for ($id = 1; $id <= $remaining; ++$id) {
                    $this->assertSame(['id' => $id, 'body' => 'pending-'.$id, 'headers' => '{"test":true}', 'available_at' => self::PENDING_AVAILABLE_AT_MILLISECONDS], $rows->fetchArray(\SQLITE3_ASSOC));
                }
                $rows->finalize();
                $this->assertSame($remaining + 1, $db->querySingle("SELECT seq FROM sqlite_sequence WHERE name = 'queue_messages'"));
            } finally {
                $db->close();
            }
        } finally {
            $fixture->remove();
        }
    }

    public function testTinyFreeListIsLeftAloneButWalIsTruncated(): void
    {
        $fixture = new IsolatedDatabase();
        try {
            $before = $this->seed($fixture, self::SMALL_PAYLOAD_BYTES, 0);
            $broker = (new BrokerFactory($fixture->path(), $fixture->path('broker.sock')))->create();
            $this->assertSame(0, $broker->run(static fn () => $broker->stop()));
            $this->assertSame(MaintenanceOutcomeEnum::SkippedBelowThreshold, $broker->maintenanceResult()->outcome);
            $this->assertWalEmpty($fixture);
            $this->assertSame($before, filesize($fixture->path()));
            $db = new \SQLite3($fixture->path());
            try {
                $freeBytes = $db->querySingle('PRAGMA freelist_count') * $db->querySingle('PRAGMA page_size');
                $this->assertGreaterThan(0, $freeBytes);
                $this->assertLessThan(max(self::MINIMUM_RECLAIMABLE_BYTES, $before / self::FREE_PAGE_RATIO_DENOMINATOR), $freeBytes);
            } finally {
                $db->close();
            }
        } finally {
            $fixture->remove();
        }
    }

    public function testMaintenanceErrorDoesNotChangeSuccessfulDrainStatus(): void
    {
        $fixture = new IsolatedDatabase();
        try {
            $this->seed($fixture, self::LARGE_PAYLOAD_BYTES, 7);
            $schema = new \SQLite3($fixture->path());
            try {
                $schema->createCollation('unavailable', strcmp(...));
                $schema->exec('CREATE TABLE other (value TEXT COLLATE unavailable)');
                $schema->exec('CREATE INDEX other_values ON other(value)');
            } finally {
                $schema->close();
            }
            $broker = (new BrokerFactory($fixture->path(), $fixture->path('broker.sock')))->create();
            $this->assertSame(0, $broker->run(static fn () => $broker->stop()));
            $result = $broker->maintenanceResult();
            $this->assertSame(MaintenanceOutcomeEnum::Failed, $result->outcome);
            $this->assertStringContainsString('no such collation sequence', $result->error);
            $db = new \SQLite3($fixture->path());
            try {
                $db->createCollation('unavailable', strcmp(...));
                $this->assertSame(7, $db->querySingle('SELECT count(*) FROM queue_messages'));
                $this->assertSame('ok', $db->querySingle('PRAGMA integrity_check'));
            } finally {
                $db->close();
            }
        } finally {
            $fixture->remove();
        }
    }

    public function testAlreadyCancelledMaintenanceDoesNotTouchDatabase(): void
    {
        $fixture = new IsolatedDatabase();
        try {
            $before = $this->seed($fixture, self::LARGE_PAYLOAD_BYTES, 7);
            $storage = SqliteQueueStorage::open($fixture->path());
            try {
                $cancel = new DeferredCancellation();
                $cancel->cancel(new \RuntimeException('Maintenance budget already exhausted.'));
                $result = $storage->maintain($cancel->getCancellation());
                $this->assertSame(MaintenanceOutcomeEnum::DeadlineReached, $result->outcome);
                $this->assertSame('Maintenance budget already exhausted.', $result->error);
            } finally {
                $storage->close();
            }
            clearstatcache(true, $fixture->path());
            $this->assertSame($before, filesize($fixture->path()));
        } finally {
            $fixture->remove();
        }
    }

    public function testLiveWalIsTruncatedBeforeConnectionCloses(): void
    {
        $fixture = new IsolatedDatabase();
        try {
            $storage = SqliteQueueStorage::open($fixture->path());
            try {
                $messages = intdiv(self::LARGE_PAYLOAD_BYTES, self::SMALL_PAYLOAD_BYTES);
                for ($i = 0; $i < $messages; ++$i) {
                    $storage->insert('test', str_repeat('a', self::SMALL_PAYLOAD_BYTES), '{}', 0);
                }
                for ($i = 0; $i < $messages; ++$i) {
                    $claim = $storage->claim('test', 'owner', 'epoch', 'token', self::VISIBILITY_MILLISECONDS);
                    $this->assertNotNull($claim);
                    $storage->settle($claim['id'], 'token', 'owner', 'epoch');
                }
                clearstatcache();
                $this->assertGreaterThan(0, filesize($fixture->path().'-wal'));
                $cancellation = new DeferredCancellation();
                $result = $storage->maintain($cancellation->getCancellation());
                $this->assertSame(MaintenanceOutcomeEnum::Completed, $result->outcome, $result->error ?? 'No SQLite error');
                $this->assertWalEmpty($fixture);
            } finally {
                $storage->close();
            }
        } finally {
            $fixture->remove();
        }
    }

    public function testLowFreePageRatioSkipsVacuumEvenAboveMinimumBytes(): void
    {
        $fixture = new IsolatedDatabase();
        try {
            $this->seed($fixture, self::LARGE_PAYLOAD_BYTES, 0);
            $db = new \SQLite3($fixture->path());
            try {
                // Reuse existing free pages, then free one of eight equal-size payloads.
                for ($i = 0; $i < 8; ++$i) {
                    $db->exec("INSERT INTO queue_messages(queue,body,headers,available_at) VALUES ('test',zeroblob(".self::LARGE_PAYLOAD_BYTES."),X'',0)");
                }
                $db->exec('DELETE FROM queue_messages WHERE id=(SELECT max(id) FROM queue_messages)');
                $this->assertGreaterThanOrEqual(self::MINIMUM_RECLAIMABLE_BYTES, $db->querySingle('PRAGMA freelist_count') * $db->querySingle('PRAGMA page_size'));
            } finally {
                $db->close();
            }
            clearstatcache();
            $before = filesize($fixture->path());
            $broker = (new BrokerFactory($fixture->path(), $fixture->path('broker.sock')))->create();
            $this->assertSame(0, $broker->run(static fn () => $broker->stop()));
            $this->assertSame(MaintenanceOutcomeEnum::SkippedBelowThreshold, $broker->maintenanceResult()->outcome);
            $this->assertWalEmpty($fixture);
            $this->assertSame($before, filesize($fixture->path()));
        } finally {
            $fixture->remove();
        }
    }

    public function testExternalReaderReportsBusy(): void
    {
        $fixture = new IsolatedDatabase();
        try {
            $this->seed($fixture, self::LARGE_PAYLOAD_BYTES, 7);
            $connection = (new SqliteConnector())->connect((new SqliteConfig($fixture->path()))
                ->withJournalMode(SqliteJournalMode::Wal)
                ->withBusyTimeout(0)
                ->withWorkerOperations([QueueWorkerProtocol::OPERATION_NAME => QueueWorkerOperation::class]));
            $storage = SqliteQueueStorage::fromConnection($connection, SqliteSynchronousMode::Normal);
            $reader = new \SQLite3($fixture->path());
            try {
                $reader->exec('BEGIN');
                $this->assertSame(7, $reader->querySingle('SELECT count(*) FROM queue_messages'));
                $storage->insert('test', '', '', 0);
                $cancellation = new DeferredCancellation();
                $this->assertSame(MaintenanceOutcomeEnum::Busy, $storage->maintain($cancellation->getCancellation())->outcome);
                $reader->exec('ROLLBACK');
                $this->assertSame(8, $reader->querySingle('SELECT count(*) FROM queue_messages'));
            } finally {
                $storage->close();
                $reader->close();
            }
        } finally {
            $fixture->remove();
        }
    }

    public function testDeadlineDuringMaintenanceDoesNotFailHealthyDrain(): void
    {
        $fixture = new IsolatedDatabase();
        try {
            $this->seed($fixture, self::LARGE_PAYLOAD_BYTES, 7);
            $broker = (new BrokerFactory($fixture->path(), $fixture->path('broker.sock')))->create();
            $code = $broker->run(function () use ($broker): void {
                $broker->stop();
                EventLoop::defer(function () use ($broker): void {
                    $this->assertTrue((new \ReflectionProperty(Broker::class, 'maintenancePhase'))->getValue($broker));
                    $this->fireShutdownDeadline($broker);
                });
            });
            $this->assertSame(0, $code);
            $this->assertSame(MaintenanceOutcomeEnum::DeadlineReached, $broker->maintenanceResult()->outcome);
            $this->assertSame('Broker shutdown budget exhausted.', $broker->maintenanceResult()->error);
            $db = new \SQLite3($fixture->path());
            try {
                $this->assertSame(7, $db->querySingle('SELECT count(*) FROM queue_messages'));
                $this->assertSame('ok', $db->querySingle('PRAGMA integrity_check'));
            } finally {
                $db->close();
            }
        } finally {
            $fixture->remove();
        }
    }

    public static function notifierShutdownModes(): iterable
    {
        yield 'release lookup' => [false];
        yield 'expire original shutdown budget' => [true];
    }

    #[DataProvider('notifierShutdownModes')]
    public function testInFlightNotifierLookupDrainsBeforeMaintenanceAndLockRelease(bool $expire): void
    {
        $fixture = new IsolatedDatabase();
        $previous = getenv(DeadlineQueueWorkerOperation::CONTROL_ENVIRONMENT);
        $controlPath = $fixture->path('control.json');
        putenv(DeadlineQueueWorkerOperation::CONTROL_ENVIRONMENT.'='.$controlPath);
        $server = listen('127.0.0.1:0');
        try {
            $broker = (new BrokerFactory($fixture->path(), $fixture->path('broker.sock'), workerOperation: DeadlineQueueWorkerOperation::class))->create();
            $running = async($broker->run(...));
            $running->ignore();
            $client = Client::connect($fixture->path('broker.sock'));
            try {
                file_put_contents($controlPath, json_encode(['operation' => QueueStorageOperation::Eligibility->value, 'uri' => 'tcp://'.$server->getAddress()->toString()], \JSON_THROW_ON_ERROR));
                $waiting = async(static fn (): bool => $client->wait('empty', self::WAIT_TIMEOUT_MILLISECONDS));
                $waiting->ignore();
                $barrier = $server->accept(new TimeoutCancellation(self::SAFETY_SECONDS));
                try {
                    $this->assertSame(QueueStorageOperation::Eligibility->value, (new BufferedReader($barrier))->readUntil("\n", new TimeoutCancellation(self::SAFETY_SECONDS)));
                    $broker->stop();
                    $safety = new TimeoutCancellation(self::SAFETY_SECONDS);
                    while (!(new \ReflectionProperty(Broker::class, 'maintenancePhase'))->getValue($broker)) {
                        $turn = new DeferredFuture();
                        EventLoop::defer($turn->complete(...));
                        $turn->getFuture()->await($safety);
                    }
                    $this->assertFalse($running->isComplete(), 'The serial drain must wait behind the held notifier lookup.');
                    try {
                        new BrokerLifetimeLocks($fixture->path(), $fixture->path('broker.sock'));
                        $this->fail('Maintenance must retain the database lifetime lock.');
                    } catch (\RuntimeException $error) {
                        $this->assertStringContainsString('lock', $error->getMessage());
                    }
                    if ($expire) {
                        $this->fireShutdownDeadline($broker);
                    } else {
                        $barrier->write("release\n");
                    }
                    $this->assertSame(0, $running->await(new TimeoutCancellation(self::SAFETY_SECONDS)));
                    $this->assertSame($expire ? MaintenanceOutcomeEnum::DeadlineReached : MaintenanceOutcomeEnum::SkippedBelowThreshold, $broker->maintenanceResult()->outcome, $broker->maintenanceResult()->error ?? 'No SQLite error');
                } finally {
                    $barrier->close();
                }
            } finally {
                $broker->stop();
                $client->close();
                $running->await(new TimeoutCancellation(self::SAFETY_SECONDS));
            }
        } finally {
            $server->close();
            putenv(false === $previous ? DeadlineQueueWorkerOperation::CONTROL_ENVIRONMENT : DeadlineQueueWorkerOperation::CONTROL_ENVIRONMENT.'='.$previous);
            $fixture->remove();
        }
    }

    public function testBrokerRebuildsLegacy4KibQueueOnceAndGuardsLookalikes(): void
    {
        $fixture = new IsolatedDatabase();
        try {
            $this->seed($fixture, self::SMALL_PAYLOAD_BYTES, 2, 4_096);
            SqliteQueueStorage::open($fixture->path())->close();
            $db = new \SQLite3($fixture->path());
            try {
                $this->assertSame(4_096, $db->querySingle('PRAGMA page_size'));
            } finally {
                $db->close();
            }

            $broker = (new BrokerFactory($fixture->path(), $fixture->path('broker.sock')))->create();
            $storage = (new \ReflectionProperty($broker, 'storage'))->getValue($broker);
            $this->assertInstanceOf(SqliteQueueStorage::class, $storage);
            $this->assertSame(SqliteSynchronousMode::Normal, $storage->synchronousMode());
            $this->assertSame(0, $broker->run(static fn () => $broker->stop()));
            $db = new \SQLite3($fixture->path());
            try {
                $this->assertSame(1_024, $db->querySingle('PRAGMA page_size'));
                $this->assertSame('wal', strtolower((string) $db->querySingle('PRAGMA journal_mode')));
                $this->assertSame(0, $db->querySingle('PRAGMA user_version'));
                $this->assertSame('ok', $db->querySingle('PRAGMA integrity_check'));
                $this->assertSame(3, $db->querySingle("SELECT seq FROM sqlite_sequence WHERE name = 'queue_messages'"));
                $rows = $db->query('SELECT id, body, headers, available_at FROM queue_messages ORDER BY id');
                for ($id = 1; $id <= 2; ++$id) {
                    $this->assertSame(
                        ['id' => $id, 'body' => 'pending-'.$id, 'headers' => '{"test":true}', 'available_at' => self::PENDING_AVAILABLE_AT_MILLISECONDS],
                        $rows->fetchArray(\SQLITE3_ASSOC),
                    );
                }
                $rows->finalize();
                $schemaVersion = $db->querySingle('PRAGMA schema_version');
            } finally {
                $db->close();
            }

            $reopen = (new BrokerFactory($fixture->path(), $fixture->path('broker.sock')))->create();
            $this->assertSame(0, $reopen->run(static fn () => $reopen->stop()));
            $db = new \SQLite3($fixture->path());
            try {
                $this->assertSame($schemaVersion, $db->querySingle('PRAGMA schema_version'), 'Reopen must not VACUUM again.');
            } finally {
                $db->close();
            }
        } finally {
            $fixture->remove();
        }

        $cases = [
            [2_048, 0, QueueSql::SCHEMA_SQL],
            [4_096, 7, QueueSql::SCHEMA_SQL],
            [4_096, 0, str_replace('INTEGER PRIMARY KEY AUTOINCREMENT', 'INTEGER PRIMARY KEY', QueueSql::SCHEMA_SQL)],
            [4_096, 0, str_replace("CHECK (typeof(body) = 'blob')", '', QueueSql::SCHEMA_SQL)],
            [4_096, 0, QueueSql::SCHEMA_SQL."\nCREATE TABLE sqliteXextra (id INTEGER PRIMARY KEY);"],
        ];
        foreach ($cases as [$pageSize, $version, $sql]) {
            $guard = new IsolatedDatabase();
            try {
                $db = new \SQLite3($guard->path());
                try {
                    $db->exec('PRAGMA page_size='.$pageSize.'; PRAGMA journal_mode=wal;'.$sql.(0 !== $version ? '; PRAGMA user_version='.$version : ''));
                } finally {
                    $db->close();
                }
                chmod($guard->path(), 0o600);
                $broker = (new BrokerFactory($guard->path(), $guard->path('broker.sock')))->create();
                $this->assertSame(0, $broker->run(static fn () => $broker->stop()));
                $db = new \SQLite3($guard->path());
                try {
                    $this->assertSame($pageSize, $db->querySingle('PRAGMA page_size'));
                    $this->assertSame($version, $db->querySingle('PRAGMA user_version'));
                } finally {
                    $db->close();
                }
            } finally {
                $guard->remove();
            }
        }
    }

    public function testFailedRebuildVerificationPersistsPendingStateUntilRepaired(): void
    {
        $fixture = new IsolatedDatabase();
        try {
            $this->seed($fixture, self::SMALL_PAYLOAD_BYTES, 1, 4_096);
            $db = new \SQLite3($fixture->path());
            try {
                $db->exec("PRAGMA ignore_check_constraints=ON; INSERT INTO queue_messages(queue,body,headers,available_at) VALUES ('bad',X'01',X'',-1);");
            } finally {
                $db->close();
            }
            for ($i = 0; $i < 2; ++$i) {
                try {
                    (new BrokerFactory($fixture->path(), $fixture->path('broker.sock')))->create();
                    $this->fail('Expected failed verification.');
                } catch (\RuntimeException $e) {
                    $this->assertStringContainsString('integrity check', $e->getMessage());
                }
                $this->assertFileDoesNotExist($fixture->path('broker.sock'));
            }
            $db = new \SQLite3($fixture->path());
            try {
                $this->assertSame(1_024, $db->querySingle('PRAGMA page_size'));
                $pendingVersion = (int) $db->querySingle('PRAGMA user_version');
                $this->assertNotSame(0, $pendingVersion);
                $db->exec('DELETE FROM queue_messages WHERE available_at < 0');
            } finally {
                $db->close();
            }
            $broker = (new BrokerFactory($fixture->path(), $fixture->path('broker.sock')))->create();
            $this->assertSame(0, $broker->run(static fn () => $broker->stop()));
            $db = new \SQLite3($fixture->path());
            try {
                $this->assertSame(0, $db->querySingle('PRAGMA user_version'));
                $this->assertSame('ok', $db->querySingle('PRAGMA integrity_check'));
                $this->assertSame(1, $db->querySingle('SELECT count(*) FROM queue_messages'));
                $this->assertSame('pending-1', $db->querySingle('SELECT body FROM queue_messages WHERE id = 1'));
            } finally {
                $db->close();
            }
        } finally {
            $fixture->remove();
        }
        $interrupted = new IsolatedDatabase();
        try {
            $this->seed($interrupted, self::SMALL_PAYLOAD_BYTES, 1, 4_096);
            $db = new \SQLite3($interrupted->path());
            try {
                $db->exec('PRAGMA user_version='.$pendingVersion);
            } finally {
                $db->close();
            }
            $broker = (new BrokerFactory($interrupted->path(), $interrupted->path('broker.sock')))->create();
            $this->assertSame(0, $broker->run(static fn () => $broker->stop()));
            $db = new \SQLite3($interrupted->path());
            try {
                $this->assertSame(1_024, $db->querySingle('PRAGMA page_size'));
                $this->assertSame(0, $db->querySingle('PRAGMA user_version'));
                $this->assertSame('pending-1', $db->querySingle('SELECT body FROM queue_messages WHERE id = 1'));
            } finally {
                $db->close();
            }
        } finally {
            $interrupted->remove();
        }
    }

    private function fireShutdownDeadline(Broker $broker): void
    {
        $timerId = (new \ReflectionProperty(Broker::class, 'shutdownTimer'))->getValue($broker);
        $driver = EventLoop::getDriver();
        $reflection = new \ReflectionObject($driver);
        while (!$reflection->hasProperty('callbacks')) {
            $reflection = $reflection->getParentClass();
        }
        $callbacks = $reflection->getProperty('callbacks')->getValue($driver);
        $timer = $callbacks[$timerId];
        $this->assertInstanceOf(TimerCallback::class, $timer);
        ($timer->closure)($timerId);
    }

    private function seed(IsolatedDatabase $fixture, int $payloadBytes, int $remaining, int $pageSize = 1_024): int
    {
        $db = new \SQLite3($fixture->path());
        $db->enableExceptions(true);
        try {
            $db->exec('PRAGMA page_size='.$pageSize);
            $db->exec('PRAGMA auto_vacuum=NONE');
            $db->exec(QueueSql::SCHEMA_SQL);
            for ($id = 1; $id <= $remaining; ++$id) {
                $db->exec("INSERT INTO queue_messages(queue,body,headers,available_at) VALUES ('test',CAST('pending-".$id."' AS BLOB),CAST('{\"test\":true}' AS BLOB),".self::PENDING_AVAILABLE_AT_MILLISECONDS.')');
            }
            $db->exec("INSERT INTO queue_messages(queue,body,headers,available_at) VALUES ('garbage',zeroblob(".$payloadBytes."),X'',0)");
            $db->exec("DELETE FROM queue_messages WHERE queue='garbage'");
        } finally {
            $db->close();
        }
        chmod($fixture->path(), 0o600);
        clearstatcache(true, $fixture->path());

        return filesize($fixture->path());
    }

    private function assertWalEmpty(IsolatedDatabase $fixture): void
    {
        clearstatcache();
        $wal = $fixture->path().'-wal';
        $this->assertTrue(!file_exists($wal) || 0 === filesize($wal));
    }
}
