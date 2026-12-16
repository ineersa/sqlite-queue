<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Broker;

use Amp\Cancellation;
use Amp\CompositeCancellation;
use Amp\TimeoutCancellation;
use Fabpot\Amp\Sqlite\SqliteConnector;
use Fabpot\Amp\Sqlite\Worker\Operation;
use Ineersa\SqliteQueue\Protocol\ProtocolLimits;
use Ineersa\SqliteQueue\Queue;
use Ineersa\SqliteQueue\Sqlite\QueueWorkerOperation;
use Ineersa\SqliteQueue\Sqlite\SqliteQueueStorage;
use Ineersa\SqliteQueue\Sqlite\SqliteSecureDeleteMode;
use Ineersa\SqliteQueue\Sqlite\SqliteSynchronousMode;
use Revolt\EventLoop;
use Symfony\Component\Filesystem\Exception\IOException;
use Symfony\Component\Filesystem\Filesystem;

use function Amp\Socket\listen;

/**
 * Acquires every resource a Broker needs, then hands over a fully initialized service.
 *
 * Steps release in reverse order when a later step fails, so a partial startup never
 * keeps lifetime locks, a socket, or open storage. Failed steps are best-effort:
 * the original failure is what the caller receives.
 */
final class BrokerFactory
{
    /**
     * @param SqliteSynchronousMode   $synchronous                    NORMAL is the product default; FULL enables stronger commit durability
     * @param int                     $visibilityTimeout              redelivery delay in milliseconds; defaults to Queue::DEFAULT_VISIBILITY_TIMEOUT_MILLISECONDS
     * @param (\Closure(): int)|null  $clock                          notifier wall-clock milliseconds; mutation clocks run in the worker
     * @param ?Cancellation           $cancellation                   cooperative cancellation for the blocking startup only; serving cancellation stays on Broker::run()
     * @param class-string<Operation> $workerOperation                worker implementation with its own injected clock
     * @param float                   $storageOperationTimeoutSeconds overall storage startup and per-operation budgets in seconds
     * @param ProtocolLimits          $limits                         configurable payload and connection budgets; defaults preserve published v1 limits
     * @param SqliteConnector         $connector                      driver connector; default keeps the driver's ProcessContextFactory isolation
     * @param SqliteSecureDeleteMode  $secureDelete                   FAST is the default; ON zeroes freed overflow pages immediately at higher write volume
     */
    public function __construct(
        private readonly string $database,
        private readonly string $endpoint,
        private readonly int $visibilityTimeout = Queue::DEFAULT_VISIBILITY_TIMEOUT_MILLISECONDS,
        private readonly ?\Closure $clock = null,
        private readonly ?Cancellation $cancellation = null,
        private readonly SqliteSynchronousMode $synchronous = SqliteSynchronousMode::Normal,
        private readonly string $workerOperation = QueueWorkerOperation::class,
        private readonly float $storageOperationTimeoutSeconds = Broker::STORAGE_OPERATION_TIMEOUT_SECONDS,
        private readonly ProtocolLimits $limits = new ProtocolLimits(),
        // Ordinary callers keep the driver's default ProcessContextFactory isolation without constructing the connector.
        private readonly SqliteConnector $connector = new SqliteConnector(),
        private readonly SqliteSecureDeleteMode $secureDelete = SqliteSecureDeleteMode::Fast,
    ) {
        if ($visibilityTimeout <= 0) {
            throw new \InvalidArgumentException('Visibility timeout must be positive milliseconds.');
        }
        if (!is_finite($storageOperationTimeoutSeconds)) {
            throw new \InvalidArgumentException('Storage operation timeout must be finite seconds.');
        }
        if ($storageOperationTimeoutSeconds <= 0) {
            throw new \InvalidArgumentException('Storage operation timeout must be positive seconds.');
        }
    }

    public function create(): Broker
    {
        // Capability check before acquisition: private path validation calls posix_geteuid(),
        // and a disabled extension would otherwise surface as an undefined-function Error
        // halfway through startup.
        if (!\function_exists('posix_geteuid')) {
            throw new \RuntimeException('The broker requires the posix extension to validate file ownership.');
        }
        if (!\extension_loaded('sqlite3')) {
            throw new \RuntimeException('The broker requires the sqlite3 extension.');
        }
        /** @var list<callable(): void> */
        $release = [];
        $filesystem = new Filesystem();
        try {
            $this->assertNotCancelled();
            $locks = new BrokerLifetimeLocks($this->database, $this->endpoint);
            $release[] = $locks->close(...);
            $this->prepareDatabaseFile($locks->database, $filesystem);
            clearstatcache(true, $locks->endpoint);
            if ($filesystem->exists($locks->endpoint) || is_link($locks->endpoint)) {
                throw new \RuntimeException('Endpoint already exists; it will not be removed without verified ownership.');
            }

            $this->assertNotCancelled();
            $startupDeadline = new TimeoutCancellation($this->storageOperationTimeoutSeconds, 'Broker storage startup deadline expired.');
            $startupCancellation = null === $this->cancellation ? $startupDeadline : new CompositeCancellation($this->cancellation, $startupDeadline);
            $storage = SqliteQueueStorage::openForBroker($locks->database, $this->synchronous, $startupCancellation, $this->workerOperation, $this->limits, $this->connector, $this->secureDelete);
            unset($startupCancellation, $startupDeadline);
            $release[] = $storage->close(...);
            $clock = $this->clock ?? static fn (): int => (int) floor(microtime(true) * 1000);
            $queue = new Queue($storage, $this->visibilityTimeout);

            $this->assertNotCancelled();
            $mask = umask(0077);
            try {
                $server = listen('unix://'.$locks->endpoint);
            } finally {
                umask($mask);
            }
            $release[] = $server->close(...);
            $socketIdentity = SocketIdentity::fromEndpoint($locks->endpoint);
            $release[] = static function () use ($socketIdentity, $locks, $filesystem): void {
                if ($socketIdentity->matches($locks->endpoint)) {
                    $filesystem->remove($locks->endpoint);
                }
            };
            try {
                $filesystem->chmod($locks->endpoint, 0600);
            } catch (IOException $error) {
                throw new \RuntimeException('Cannot make socket private.', 0, $error);
            }

            // One safe checkpoint before readiness so queued signal callbacks can be observed.
            $this->yieldToEventLoop();
            $this->assertNotCancelled();

            return new Broker($server, $queue, $storage, $locks, $socketIdentity, $clock, $this->storageOperationTimeoutSeconds, $this->limits);
        } catch (\Throwable $error) {
            foreach (array_reverse($release) as $step) {
                try {
                    $step();
                } catch (\Throwable) {
                }
            }
            throw $error;
        }
    }

    private function assertNotCancelled(): void
    {
        $this->cancellation?->throwIfRequested();
    }

    private function yieldToEventLoop(): void
    {
        $suspension = EventLoop::getSuspension();
        $callback = EventLoop::defer(static function () use ($suspension): void {
            $suspension->resume();
        });
        try {
            $suspension->suspend();
        } finally {
            EventLoop::cancel($callback);
        }
    }

    private function prepareDatabaseFile(string $path, Filesystem $filesystem): void
    {
        clearstatcache(true, $path);
        if (is_link($path)) {
            throw new \RuntimeException('Database path must be a regular file, not a symlink.');
        }
        if (!$filesystem->exists($path)) {
            $mask = umask(0077);
            try {
                $filesystem->touch($path);
            } catch (IOException $error) {
                throw new \RuntimeException('Cannot open database file.', 0, $error);
            } finally {
                umask($mask);
            }
            try {
                $filesystem->chmod($path, 0600);
            } catch (IOException $error) {
                throw new \RuntimeException('Cannot open database file.', 0, $error);
            }
            clearstatcache(true, $path);
        }
        // Native stat has no Symfony equivalent; checking here keeps the hardlink, owner,
        // and mode defenses on the database file that this broker will actually use.
        $stat = stat($path);
        if (false === $stat || !is_file($path) || $stat['uid'] !== posix_geteuid() || 0 !== ($stat['mode'] & 0077) || 1 !== $stat['nlink']) {
            throw new \RuntimeException('Database unavailable or file is not private and singly linked.');
        }
    }
}
