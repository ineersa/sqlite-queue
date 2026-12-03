<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Tests\Broker;

use Amp\DeferredCancellation;
use Fabpot\Amp\Sqlite\SqliteWorkerOperationConnection;
use Fabpot\Amp\Sqlite\Worker\OperationExecutor;
use Ineersa\SqliteQueue\Broker\Broker;
use Ineersa\SqliteQueue\Broker\BrokerFactory;
use Ineersa\SqliteQueue\Sqlite\MaintenanceOutcomeEnum;
use Ineersa\SqliteQueue\Sqlite\QueueSql;
use Ineersa\SqliteQueue\Sqlite\SqliteQueueStorage;
use Ineersa\SqliteQueue\Tests\Support\IsolatedDatabase;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Revolt\EventLoop;
use Revolt\EventLoop\Internal\TimerCallback;

final class ShutdownMaintenanceTest extends TestCase
{
    private const int LARGE_PAYLOAD_BYTES = 2_097_152;
    private const int SMALL_PAYLOAD_BYTES = 65_536;
    private const int MINIMUM_RECLAIMABLE_BYTES = 1_048_576;
    private const int FREE_PAGE_RATIO_DENOMINATOR = 4;
    private const int PENDING_DEADLINE = 4_000_000_000_000;
    private const int VISIBILITY_MILLISECONDS = 60_000;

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
                    $this->assertSame(['id' => $id, 'body' => 'pending-'.$id, 'headers' => '{"test":true}', 'available_at' => self::PENDING_DEADLINE], $rows->fetchArray(\SQLITE3_ASSOC));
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
            $broker = (new BrokerFactory($fixture->path(), $fixture->path('broker.sock')))->create();
            $connection = $this->releaseConnection($broker);
            $connection->executeScript('PRAGMA query_only=ON');
            $this->assertSame(0, $broker->run(static fn () => $broker->stop()));
            $result = $broker->maintenanceResult();
            $this->assertSame(MaintenanceOutcomeEnum::Failed, $result->outcome);
            $this->assertNotEmpty($result->error);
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

    public function testAlreadyCancelledMaintenanceDoesNotTouchDatabase(): void
    {
        $fixture = new IsolatedDatabase();
        try {
            $before = $this->seed($fixture, self::LARGE_PAYLOAD_BYTES, 7);
            $storage = SqliteQueueStorage::open($fixture->path());
            try {
                $cancel = new DeferredCancellation();
                $cancel->cancel();
                $this->assertSame(MaintenanceOutcomeEnum::DeadlineReached, $storage->maintain($cancel->getCancellation())->outcome);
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

    public function testExternalReaderReportsBusyWithoutFailingDrain(): void
    {
        $fixture = new IsolatedDatabase();
        try {
            $this->seed($fixture, self::LARGE_PAYLOAD_BYTES, 7);
            $broker = (new BrokerFactory($fixture->path(), $fixture->path('broker.sock')))->create();
            $connection = $this->releaseConnection($broker);
            $connection->query('PRAGMA busy_timeout=0')->close();
            $reader = new \SQLite3($fixture->path());
            try {
                $reader->exec('BEGIN');
                $this->assertSame(7, $reader->querySingle('SELECT count(*) FROM queue_messages'));
                $connection->query("INSERT INTO queue_messages(queue,body,headers,available_at) VALUES ('test',X'',X'',0)")->close();
                $this->assertSame(0, $broker->run(static fn () => $broker->stop()));
                $this->assertSame(MaintenanceOutcomeEnum::Busy, $broker->maintenanceResult()->outcome);
                $reader->exec('ROLLBACK');
                $this->assertSame(8, $reader->querySingle('SELECT count(*) FROM queue_messages'));
            } finally {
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
                });
            });
            $this->assertSame(0, $code);
            $this->assertSame(MaintenanceOutcomeEnum::DeadlineReached, $broker->maintenanceResult()->outcome);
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

    private function releaseConnection(Broker $broker): SqliteWorkerOperationConnection
    {
        $storage = (new \ReflectionProperty(Broker::class, 'storage'))->getValue($broker);
        $this->assertInstanceOf(SqliteQueueStorage::class, $storage);
        $executor = (new \ReflectionProperty(SqliteQueueStorage::class, 'executor'))->getValue($storage);
        $this->assertInstanceOf(OperationExecutor::class, $executor);
        $executor->close();
        $connection = (new \ReflectionProperty(SqliteQueueStorage::class, 'connection'))->getValue($storage);
        $this->assertInstanceOf(SqliteWorkerOperationConnection::class, $connection);

        return $connection;
    }

    private function seed(IsolatedDatabase $fixture, int $payloadBytes, int $remaining): int
    {
        $db = new \SQLite3($fixture->path());
        $db->enableExceptions(true);
        try {
            $db->exec('PRAGMA auto_vacuum=NONE');
            $db->exec(QueueSql::SCHEMA_SQL);
            for ($id = 1; $id <= $remaining; ++$id) {
                $db->exec("INSERT INTO queue_messages(queue,body,headers,available_at) VALUES ('test',CAST('pending-".$id."' AS BLOB),CAST('{\"test\":true}' AS BLOB),".self::PENDING_DEADLINE.')');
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
