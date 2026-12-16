<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Broker;

use Amp\Cancellation;
use Amp\CancelledException;
use Amp\CompositeCancellation;
use Amp\DeferredCancellation;
use Amp\Future;
use Amp\Socket\ServerSocket;
use Amp\Socket\Socket;
use Amp\TimeoutCancellation;
use Amp\TimeoutException;
use Ineersa\SqliteQueue\Exception\ClientContextClosedException;
use Ineersa\SqliteQueue\Exception\InvalidReceiptException;
use Ineersa\SqliteQueue\Protocol\ControlField;
use Ineersa\SqliteQueue\Protocol\ErrorCode;
use Ineersa\SqliteQueue\Protocol\Frame;
use Ineersa\SqliteQueue\Protocol\Limits;
use Ineersa\SqliteQueue\Protocol\Operation;
use Ineersa\SqliteQueue\Protocol\ProtocolException;
use Ineersa\SqliteQueue\Protocol\ProtocolLimits;
use Ineersa\SqliteQueue\Queue;
use Ineersa\SqliteQueue\Sqlite\DTO\MaintenanceResultDTO;
use Ineersa\SqliteQueue\Sqlite\MaintenanceOutcomeEnum;
use Ineersa\SqliteQueue\Sqlite\SqliteQueueStorage;
use Ineersa\SqliteQueue\ValueObject\QueueName;
use Revolt\EventLoop;
use Symfony\Component\Filesystem\Filesystem;

use function Amp\async;

final class Broker
{
    public const int MAX_CONNECTIONS = Limits::MAX_CONNECTIONS;
    /** Whole storage call, including serial-executor ownership and worker reply, in seconds. */
    public const float STORAGE_OPERATION_TIMEOUT_SECONDS = 10;
    private const int HANDSHAKE_TIMEOUT = 5;
    private const int OPERATION_TIMEOUT = 30;
    private const int WRITE_TIMEOUT = 5;
    private const int OWNER_ID_BYTES = 32;
    /** Total budget for one shutdown, in seconds. Every awaited shutdown step shares this deadline. */
    private const int SHUTDOWN_BUDGET_SECONDS = 5;
    /** @var array<int, array{socket: Socket, ownerId: string, lifetime: DeferredCancellation, future: Future<void>}> */
    private array $clients = [];
    /** @var list<Future<void>> One close task shared by graceful draining and fatal escalation. */
    private array $shutdownTasks = [];
    private bool $stopping = false;
    private bool $started = false;
    private bool $failed = false;
    /** After a healthy drain, deadline expiry affects maintenance, not queue success. */
    private bool $maintenancePhase = false;
    private MaintenanceResultDTO $maintenanceResult;
    /**
     * One deadline for the whole shutdown, created with the broker so no shutdown path can arm a
     * second one. It is created here but armed on the first stop request: a serving broker must
     * not hold a loop watcher, so the timer is genuinely absent until shutdown is requested.
     */
    private readonly DeferredCancellation $deadline;
    /** Pending shutdown timer, or null before the first stop request and after the disarm. */
    private ?string $shutdownTimer = null;
    private readonly QueueNotifier $notifier;

    /** Fully acquired by BrokerFactory; a constructed broker is ready to serve. */
    public function __construct(
        private readonly ServerSocket $server,
        private readonly Queue $queue,
        private readonly SqliteQueueStorage $storage,
        private readonly BrokerLifetimeLocks $locks,
        private readonly SocketIdentity $socketIdentity,
        private readonly \Closure $clock,
        private readonly float $storageOperationTimeoutSeconds,
        private readonly ProtocolLimits $limits = new ProtocolLimits(),
    ) {
        if (!is_finite($storageOperationTimeoutSeconds)) {
            throw new \InvalidArgumentException('Storage operation timeout must be finite seconds.');
        }
        if ($storageOperationTimeoutSeconds <= 0) {
            throw new \InvalidArgumentException('Storage operation timeout must be positive seconds.');
        }
        $this->deadline = new DeferredCancellation();
        $this->maintenanceResult = new MaintenanceResultDTO(MaintenanceOutcomeEnum::NotAttempted, null);
        $this->notifier = new QueueNotifier(
            fn (QueueName $name, ?Cancellation $cancellation): ?int => $this->storageOperation(fn (): ?int => $this->queue->earliestEligibility($name, $cancellation)),
            $this->clock,
            function (\Throwable $error): void {
                $this->failed = true;
                $this->stop();
            },
        );
    }

    /**
     * @param (\Closure(array<string, int|string>): void)|null $ready        optional observer notified once after the socket accepts work; process creation alone is not readiness
     * @param ?Cancellation                                    $cancellation optional cooperative cancellation for the serving loop; startup cancellation belongs to BrokerFactory
     */
    public function run(?\Closure $ready = null, ?Cancellation $cancellation = null): int
    {
        if ($this->started) {
            throw new \LogicException('A broker instance can only run once.');
        }
        $this->started = true;
        $subscription = $cancellation?->subscribe(function (): void {
            $this->stop();
        });
        $failure = null;
        try {
            $cancellation?->throwIfRequested();
            if (!$this->stopping) {
                $ready?->__invoke([
                    'event' => BrokerEventEnum::Ready->value,
                    'pid' => getmypid(),
                    'storage_execution' => 'fabpot',
                    'synchronous_effective' => $this->storage->synchronousMode()->value,
                    'database' => $this->locks->database,
                    'endpoint' => $this->locks->endpoint,
                    'max_payload' => $this->limits->maxPayload,
                    'max_connections' => $this->limits->maxConnections,
                ]);
            }
            while (!$this->stopping && null !== ($socket = $this->server->accept())) {
                if (\count($this->clients) >= $this->limits->maxConnections) {
                    $socket->close();
                    continue;
                }
                $ownerId = bin2hex(random_bytes(self::OWNER_ID_BYTES));
                $lifetime = new DeferredCancellation();
                $key = spl_object_id($socket);
                $future = async(function () use ($socket, $ownerId, $lifetime, $key): void {
                    try {
                        $this->serve($socket, $ownerId, $lifetime->getCancellation());
                    } finally {
                        $socket->close();
                        $lifetime->cancel();
                        unset($this->clients[$key]);
                    }
                })->catch(function (): void {
                    $this->failed = true;
                    $this->stop();
                });
                $this->clients[$key] = ['socket' => $socket, 'ownerId' => $ownerId, 'lifetime' => $lifetime, 'future' => $future];
            }
        } catch (\Throwable $error) {
            $failure = $error;
        } finally {
            // stop() arms the shared deadline on its first call, before it closes anything, so the
            // budget already covers every step below and this path must never arm a second timer.
            $this->stop();
            $budget = $this->deadline->getCancellation();
            // Drain healthy dispatched work; fatal failures and budget expiry start close early.
            foreach ($this->clients as $client) {
                try {
                    $client['future']->await($budget);
                } catch (\Throwable $error) {
                    $failure ??= $error;
                }
            }
            if (!$this->failed && null === $failure && [] === $this->shutdownTasks) {
                $this->maintenancePhase = true;
                $this->maintenanceResult = $this->storage->maintain($budget);
                $this->maintenancePhase = false;
            }
            $this->startStorageClose();
            foreach ($this->shutdownTasks as $task) {
                try {
                    // Driver close enforces the shared budget itself. Observe its completion
                    // before releasing locks, rather than abandoning close at that same deadline.
                    $task->await();
                } catch (\Throwable $error) {
                    $failure ??= $error;
                }
            }
            $this->shutdownTasks = [];
            $this->disarmShutdownDeadline();
            if (null !== $subscription) {
                $cancellation?->unsubscribe($subscription);
            }
            try {
                $this->releaseEndpointAndLocks();
            } catch (\Throwable $error) {
                $failure ??= $error;
            }
            if (null !== $failure) {
                throw $failure;
            }
        }

        return $this->failed ? 1 : 0;
    }

    public function maintenanceResult(): MaintenanceResultDTO
    {
        return $this->maintenanceResult;
    }

    /** Non-null when automatic startup page-size conversion was deferred after a recoverable error. */
    public function startupWarning(): ?string
    {
        return $this->storage->startupWarning();
    }

    public function stop(): void
    {
        if (!$this->stopping) {
            $this->stopping = true;
            // The deadline is armed on the first shutdown request, before the server or a client
            // socket closes, so the budget covers every step that follows. Later requests, including
            // the serving loop's own stop() in its finally, share that one deadline and never rearm it.
            $this->armShutdownDeadline();
        }
        if ($this->failed) {
            $this->startStorageClose();
        }
        $this->server->close();
        $this->notifier->close();
        foreach ($this->clients as $client) {
            $client['lifetime']->cancel();
            $client['socket']->close();
        }
    }

    private function startStorageClose(): void
    {
        if ([] !== $this->shutdownTasks) {
            return;
        }
        $close = async(fn () => $this->storage->close($this->deadline->getCancellation()));
        $close->ignore();
        $this->shutdownTasks[] = $close;
    }

    /** Arms the single shutdown deadline; only the first stop request may reach this. */
    private function armShutdownDeadline(): void
    {
        $this->shutdownTimer = EventLoop::delay(self::SHUTDOWN_BUDGET_SECONDS, function (): void {
            if (!$this->maintenancePhase) {
                $this->failed = true;
            }
            $this->deadline->cancel(new \RuntimeException('Broker shutdown budget exhausted.'));
            $this->startStorageClose();
        });
    }

    /** The deadline has served its purpose once every awaited shutdown step has returned. */
    private function disarmShutdownDeadline(): void
    {
        if (null === $this->shutdownTimer) {
            return;
        }
        EventLoop::cancel($this->shutdownTimer);
        $this->shutdownTimer = null;
    }

    /**
     * Removes this broker's socket inode when it still matches, then releases the lifetime locks.
     *
     * A failed socket removal must not skip lock release.
     */
    private function releaseEndpointAndLocks(): void
    {
        $failure = null;
        if ($this->socketIdentity->matches($this->locks->endpoint)) {
            try {
                (new Filesystem())->remove($this->locks->endpoint);
            } catch (\Throwable $error) {
                $failure = $error;
            }
        }
        try {
            $this->locks->close();
        } catch (\Throwable $error) {
            $failure ??= $error;
        }
        if (null !== $failure) {
            throw $failure;
        }
    }

    private function serve(Socket $socket, string $ownerId, Cancellation $lifetime): void
    {
        $expected = 0;
        try {
            while (!$this->stopping) {
                $request = $this->readRequest($socket, $lifetime, $expected);
                if (null === $request) {
                    return;
                }
                $this->assertRunning();
                try {
                    $operation = $this->validateRequest($request, $expected);
                } catch (ProtocolException $error) {
                    $this->writeError($socket, $expected, $error->errorCode);

                    return;
                }
                if (0 === $expected) {
                    $response = new Frame(['v' => Frame::VERSION, 'id' => 0, 'ok' => true, 'result' => [
                        ControlField::MaxPayload->value => $this->limits->maxPayload,
                        ControlField::MaxConnections->value => $this->limits->maxConnections,
                    ]]);
                } else {
                    try {
                        $response = match ($operation) {
                            Operation::Wait, Operation::WaitAny => $this->dispatch($request, $operation, $ownerId, $lifetime, $expected, $socket),
                            default => $this->storageOperation(fn (): Frame => $this->dispatch($request, $operation, $ownerId, $lifetime, $expected, $socket)),
                        };
                    } catch (ClientContextClosedException) {
                        // Disconnect and shutdown cancellation end the session, not the broker.
                        return;
                    } catch (InvalidReceiptException $error) {
                        $response = self::error($expected, ErrorCode::fromReceiptException($error));
                    } catch (ProtocolException $error) {
                        if (ErrorCode::InvalidQueueName === $error->errorCode) {
                            // A bad queue name stays recoverable: the session survives and the sequence advances.
                            $response = self::error($expected, $error->errorCode);
                        } else {
                            $this->writeError($socket, $expected, $error->errorCode);

                            return;
                        }
                    } catch (\InvalidArgumentException) {
                        $this->writeError($socket, $expected, ErrorCode::InvalidRequest);

                        return;
                    } catch (\Throwable) {
                        $this->failed = true;
                        // Prefer stopping over a potentially five-second error write. The protocol
                        // already allows storage failure to close sockets before an error reply.
                        $this->stop();

                        return;
                    }
                }
                unset($request);
                Frame::write($socket, $response->encode($this->limits), new TimeoutCancellation(self::WRITE_TIMEOUT));
                unset($response);
                ++$expected;
                if ($this->stopping) {
                    return;
                }
                $this->yieldToEventLoop();
                $this->assertRunning();
                $lifetime->throwIfRequested();
            }

            return;
        } catch (ProtocolException $error) {
            $response = self::error($expected, $error->errorCode);
        } catch (CancelledException) {
            return;
        } catch (\Throwable) {
            // Read/write timeout, cancellation, or peer failure ends only this session.
            return;
        }
        try {
            Frame::write($socket, $response->encode($this->limits), new TimeoutCancellation(self::WRITE_TIMEOUT));
        } catch (\Throwable) {
            // A malformed or disconnected peer may be unable to receive its error.
        }
    }

    /**
     * @template T
     *
     * @param \Closure(): T $operation
     *
     * @return T
     */
    private function storageOperation(\Closure $operation): mixed
    {
        $this->assertRunning();
        $deadline = new DeferredCancellation();
        $timeout = $deadline->getCancellation();
        $timer = EventLoop::unreference(EventLoop::delay(
            $this->storageOperationTimeoutSeconds,
            static fn () => $deadline->cancel(new TimeoutException('Broker storage operation deadline expired; outcome may be unknown.')),
        ));
        // Expiry fails the broker even if the operation and cancellation complete together.
        $subscription = $timeout->subscribe(function (): void {
            $this->failed = true;
            $this->stop();
        });
        $future = async(function () use ($operation): mixed {
            $this->assertRunning();

            return $operation();
        });
        // Expiry abandons this await, not SQL. Driver close settles and observes the operation.
        $future->ignore();
        try {
            return $future->await($timeout);
        } finally {
            // Exception traces may retain cancellation objects; release the timer explicitly.
            EventLoop::cancel($timer);
            $timeout->unsubscribe($subscription);
        }
    }

    private function readRequest(Socket $socket, Cancellation $lifetime, int $expected): ?Frame
    {
        if (0 === $expected) {
            return Frame::read($socket, new CompositeCancellation($lifetime, new TimeoutCancellation(self::HANDSHAKE_TIMEOUT)), $this->limits);
        }

        // An established session may be idle or executing a handler. Bound partial frames,
        // not the time between requests: receipts must retain their original session owner.
        $prefix = $socket->read($lifetime, Limits::LENGTH_PREFIX_BYTES);
        if (null === $prefix) {
            return null;
        }

        return Frame::readAfterPrefix($socket, $prefix, new CompositeCancellation($lifetime, new TimeoutCancellation(self::OPERATION_TIMEOUT)), $this->limits);
    }

    /** Validation runs before dispatch so every rejection reports its own error code. */
    private function validateRequest(Frame $request, int $expected): Operation
    {
        $control = $request->control;
        if (($control[ControlField::Version->value] ?? null) !== Frame::VERSION) {
            throw new ProtocolException(ErrorCode::UnsupportedProtocolVersion, 'Unsupported protocol version.');
        }
        $name = $control[ControlField::Operation->value] ?? null;
        $operation = \is_string($name) ? Operation::tryFrom($name) : null;
        if (($control[ControlField::Id->value] ?? null) !== $expected || null === $operation) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'Invalid request sequence or operation.');
        }
        $common = [
            ControlField::Version->value,
            ControlField::Id->value,
            ControlField::Operation->value,
            ControlField::BodyLength->value,
            ControlField::HeadersLength->value,
        ];
        if ([] !== array_diff(array_keys($control), [...$common, ...$operation->allowedFields()])) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'Unsupported control field.');
        }
        if (0 === $expected && (Operation::Hello !== $operation || '' !== $request->body || '' !== $request->headers)) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'Handshake required.');
        }
        if (0 !== $expected && Operation::Hello === $operation) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'Handshake required.');
        }

        return $operation;
    }

    private function dispatch(Frame $request, Operation $operation, string $ownerId, Cancellation $lifetime, int $id, Socket $socket): Frame
    {
        if (Operation::Send === $operation) {
            return $this->store($request, $lifetime, $id);
        }
        if (Operation::Receive === $operation) {
            return $this->claim($request, $ownerId, $lifetime, $id);
        }
        if (Operation::Acknowledge === $operation || Operation::Reject === $operation) {
            return $this->settle($request, $operation, $ownerId, $lifetime, $id);
        }
        if (Operation::Keepalive === $operation) {
            return $this->keepalive($request, $ownerId, $lifetime, $id);
        }
        if (Operation::Wait === $operation) {
            return $this->awaitReadiness($request, $socket, $lifetime, $id);
        }
        if (Operation::WaitAny === $operation) {
            return $this->awaitAnyReadiness($request, $socket, $lifetime, $id);
        }
        throw new ProtocolException(ErrorCode::InvalidRequest, 'Unsupported operation.');
    }

    private function store(Frame $request, Cancellation $lifetime, int $id): Frame
    {
        $name = $this->queueName($request->control[ControlField::Queue->value] ?? null);
        $delay = $request->control[ControlField::Delay->value] ?? null;
        if (!\is_int($delay)) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'Invalid delay.');
        }
        if ($delay < 0) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'Invalid delay.');
        }

        $inserted = $this->queue->send($name, $request->body, $request->headers, $delay, $lifetime);
        // Notify only after the committed mutation, even when the publisher session is already gone.
        $this->notifier->notify($name);

        return self::ok($id, $inserted);
    }

    private function claim(Frame $request, string $ownerId, Cancellation $lifetime, int $id): Frame
    {
        $this->assertNoPayload($request);
        $name = $this->queueName($request->control[ControlField::Queue->value] ?? null);
        $delivery = $this->queue->receive($name, $ownerId, $lifetime);
        if (null === $delivery) {
            return self::ok($id, null);
        }
        // A committed claim changes visibility readiness for other waiters.
        $this->notifier->notify($name);
        if ($lifetime->isRequested()) {
            // Keep the reservation until its original expiry; do not deliver to a cancelled session.
            throw new ClientContextClosedException('The client connection lifetime was cancelled.');
        }

        return new Frame([
            ControlField::Version->value => Frame::VERSION,
            ControlField::Id->value => $id,
            ControlField::Ok->value => true,
            ControlField::Result->value => [
                ControlField::Id->value => $delivery->id,
                ControlField::Queue->value => $delivery->queue,
                ControlField::Receipt->value => $delivery->receipt,
                ControlField::AvailableAt->value => $delivery->availableAt,
                ControlField::ReservedUntil->value => $delivery->reservedUntil,
            ],
        ], $delivery->body, $delivery->headers);
    }

    private function awaitReadiness(Frame $request, Socket $socket, Cancellation $lifetime, int $id): Frame
    {
        $this->assertNoPayload($request);
        $name = $this->queueName($request->control[ControlField::Queue->value] ?? null);
        $timeout = $this->waitTimeout($request);

        return $this->runWait($id, $socket, $lifetime, 'WAIT', fn (Cancellation $waitCancellation): bool => $this->notifier->wait($name, $timeout, $waitCancellation));
    }

    private function awaitAnyReadiness(Frame $request, Socket $socket, Cancellation $lifetime, int $id): Frame
    {
        $this->assertNoPayload($request);
        $queues = $this->waitQueues($request->control[ControlField::Queues->value] ?? null);
        $timeout = $this->waitTimeout($request);

        return $this->runWait($id, $socket, $lifetime, 'WAIT_ANY', fn (Cancellation $waitCancellation): bool => $this->notifier->waitAny($queues, $timeout, $waitCancellation));
    }

    /**
     * @param \Closure(Cancellation): bool $wait
     */
    private function runWait(int $id, Socket $socket, Cancellation $lifetime, string $label, \Closure $wait): Frame
    {
        $monitor = new DeferredCancellation();
        $waitCancellation = new CompositeCancellation($lifetime, $monitor->getCancellation());
        $monitorFuture = async(static function () use ($socket, $monitor, $lifetime, $label): void {
            try {
                $chunk = $socket->read(new CompositeCancellation($lifetime, $monitor->getCancellation()));
            } catch (CancelledException) {
                return;
            } catch (\Throwable $error) {
                $monitor->cancel($error);

                return;
            }
            if (null === $chunk) {
                $monitor->cancel();

                return;
            }
            $monitor->cancel(new ProtocolException(ErrorCode::InvalidRequest, 'Pipelined bytes during '.$label.' are not allowed.'));
        });

        try {
            $ready = $wait($waitCancellation);
            $waitCancellation->throwIfRequested();
        } catch (CancelledException $error) {
            $previous = $error->getPrevious();
            if ($previous instanceof ProtocolException) {
                throw $previous;
            }
            if ($this->stopping) {
                throw new ClientContextClosedException('The broker stopped during '.$label.'.', previous: $error);
            }
            if ($lifetime->isRequested()) {
                throw new ClientContextClosedException('The client connection lifetime was cancelled.', previous: $error);
            }
            throw new ClientContextClosedException('The client connection closed during '.$label.'.', previous: $error);
        } finally {
            $monitor->cancel();
            try {
                $monitorFuture->await();
            } catch (\Throwable) {
                $monitorFuture->ignore();
            }
        }

        return self::ok($id, $ready);
    }

    private function waitTimeout(Frame $request): int
    {
        $timeout = $request->control[ControlField::WaitMilliseconds->value] ?? null;
        if (!\is_int($timeout)) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'Invalid wait timeout.');
        }
        if ($timeout < 0) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'Wait timeout must be nonnegative milliseconds.');
        }
        if ($timeout > Limits::MAX_WAIT_MILLISECONDS) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'Wait timeout exceeds the protocol maximum.');
        }

        return $timeout;
    }

    /**
     * @return list<QueueName>
     */
    private function waitQueues(mixed $queues): array
    {
        if (!\is_array($queues)) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'WAIT_ANY queues must be an array.');
        }
        if ([] === $queues) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'WAIT_ANY requires at least one queue.');
        }
        if (\count($queues) > Limits::MAX_WAIT_QUEUES) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'WAIT_ANY exceeds the maximum queue count.');
        }
        if (false === array_is_list($queues)) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'WAIT_ANY queues must be a list.');
        }
        $selected = [];
        $seen = [];
        foreach ($queues as $queue) {
            $name = $this->queueName($queue);
            if (isset($seen[$name->value])) {
                throw new ProtocolException(ErrorCode::InvalidRequest, 'WAIT_ANY queue names must be unique.');
            }
            $seen[$name->value] = true;
            $selected[] = $name;
        }

        return $selected;
    }

    private function keepalive(Frame $request, string $ownerId, Cancellation $lifetime, int $id): Frame
    {
        $this->assertNoPayload($request);
        $receipt = $request->control[ControlField::Receipt->value] ?? null;
        if (!\is_string($receipt)) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'KEEPALIVE receipt must be a string.');
        }
        $minimum = $request->control[ControlField::KeepaliveMilliseconds->value] ?? null;
        if (!\is_int($minimum)) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'KEEPALIVE duration must be an integer.');
        }
        if ($minimum < 0) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'KEEPALIVE duration must be nonnegative milliseconds.');
        }

        return self::ok($id, $this->queue->keepalive($receipt, $ownerId, $minimum, $lifetime));
    }

    private function settle(Frame $request, Operation $operation, string $ownerId, Cancellation $lifetime, int $id): Frame
    {
        $this->assertNoPayload($request);
        $receipt = $request->control[ControlField::Receipt->value] ?? null;
        if (!\is_string($receipt)) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'Missing receipt.');
        }
        if (Operation::Acknowledge === $operation) {
            $this->queue->acknowledge($receipt, $ownerId, $lifetime);
        } else {
            $this->queue->reject($receipt, $ownerId, $lifetime);
        }

        return self::ok($id, null);
    }

    private function queueName(mixed $name): QueueName
    {
        if (!\is_string($name)) {
            throw new ProtocolException(ErrorCode::InvalidQueueName, 'Invalid queue name.');
        }
        try {
            return new QueueName($name);
        } catch (\InvalidArgumentException) {
            throw new ProtocolException(ErrorCode::InvalidQueueName, 'Invalid queue name.');
        }
    }

    private function assertNoPayload(Frame $request): void
    {
        if ('' !== $request->body || '' !== $request->headers) {
            throw new ProtocolException(ErrorCode::InvalidRequest, 'Unexpected application payload.');
        }
    }

    private static function ok(int $id, int|bool|null $result): Frame
    {
        return new Frame([
            ControlField::Version->value => Frame::VERSION,
            ControlField::Id->value => $id,
            ControlField::Ok->value => true,
            ControlField::Result->value => $result,
        ]);
    }

    private static function error(int $id, ErrorCode $code): Frame
    {
        return new Frame([
            ControlField::Version->value => Frame::VERSION,
            ControlField::Id->value => $id,
            ControlField::Ok->value => false,
            ControlField::Error->value => [ControlField::Code->value => $code->value],
        ]);
    }

    /** Best-effort error reply: a malformed or disconnected peer may be unable to receive it. */
    private function writeError(Socket $socket, int $id, ErrorCode $code): void
    {
        try {
            Frame::write($socket, self::error($id, $code)->encode($this->limits), new TimeoutCancellation(self::WRITE_TIMEOUT));
        } catch (\Throwable) {
        }
    }

    private function assertRunning(): void
    {
        // Shutdown may have run in another fiber while a frame read was suspended.
        if ($this->stopping) {
            throw new ProtocolException(ErrorCode::BrokerShuttingDown, 'Broker is stopping.');
        }
    }

    /** One next-iteration checkpoint after a completed public response, outside transactions. */
    private function yieldToEventLoop(): void
    {
        if ($this->stopping) {
            return;
        }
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
}
