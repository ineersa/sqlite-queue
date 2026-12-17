<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Tests\Broker;

use Amp\DeferredCancellation;
use Amp\DeferredFuture;
use Amp\Future;
use Amp\Socket\Socket;
use Amp\TimeoutCancellation;
use Ineersa\SqliteQueue\Broker\Broker;
use Ineersa\SqliteQueue\Broker\BrokerFactory;
use Ineersa\SqliteQueue\Broker\QueueNotifier;
use Ineersa\SqliteQueue\Client;
use Ineersa\SqliteQueue\Exception\InvalidReceiptException;
use Ineersa\SqliteQueue\Exception\TransportException;
use Ineersa\SqliteQueue\Protocol\ErrorCode;
use Ineersa\SqliteQueue\Protocol\Frame;
use Ineersa\SqliteQueue\Protocol\Limits;
use Ineersa\SqliteQueue\Protocol\ProtocolLimits;
use Ineersa\SqliteQueue\Queue;
use Ineersa\SqliteQueue\Tests\Broker\Fixtures\GatingServerSocket;
use Ineersa\SqliteQueue\Tests\Broker\Fixtures\WriteGate;
use Ineersa\SqliteQueue\Tests\Support\ClockFile;
use Ineersa\SqliteQueue\Tests\Support\ControlledQueueWorkerOperation;
use Ineersa\SqliteQueue\Tests\Support\IsolatedDatabase;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\TestCase;
use Revolt\EventLoop;
use Revolt\EventLoop\Internal\TimerCallback;

use function Amp\async;
use function Amp\Socket\connect;

final class BrokerTest extends TestCase
{
    /** Harness safety timeout, not a correctness threshold. */
    private const int SHUTDOWN_BOUND_SECONDS = 10;
    private const int HANDSHAKE_READ_TIMEOUT_SECONDS = 5;
    private const int FRAME_READ_TIMEOUT_SECONDS = 30;
    private ?IsolatedDatabase $database = null;
    private ?Broker $broker = null;
    /** @var Future<int>|null */
    private ?Future $brokerFuture = null;
    private string $endpoint = '';
    /** @var list<string> */
    private array $endpointDirectories = [];
    /** @var list<Client> */
    private array $clients = [];
    /** @var list<Socket> */
    private array $peers = [];
    private int $now = 1_700_000_000_000 {
        set {
            $this->now = $value;
            ClockFile::set($this->database->path(), $value);
        }
    }

    protected function setUp(): void
    {
        parent::setUp();
        $this->database = new IsolatedDatabase();
    }

    protected function tearDown(): void
    {
        try {
            foreach ($this->clients as $client) {
                $client->close();
            }
            foreach ($this->peers as $peer) {
                $peer->close();
            }
            $this->clients = [];
            $this->peers = [];
            $this->broker?->stop();
            if (null !== $this->brokerFuture) {
                $this->assertSame(0, $this->brokerFuture->await(new TimeoutCancellation(10)));
            }
        } finally {
            $this->broker = null;
            $this->brokerFuture = null;
            foreach ($this->endpointDirectories as $directory) {
                @unlink($directory.'/q.sock');
                @rmdir($directory);
            }
            $this->endpointDirectories = [];
            $this->database?->remove();
        }

        parent::tearDown();
    }

    public function testIdleReceiptOwnerHasNoFrameDeadlineAndCanStillAcknowledge(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker(clock: fn (): int => $this->now);
            $client = $this->connectClient();
            $client->send('jobs', 'held during a handler');
            $delivery = $client->receive('jobs');
            $this->assertNotNull($delivery);
            $this->turn();
            $this->assertSame([], $this->readTimeoutTimers(self::FRAME_READ_TIMEOUT_SECONDS), 'An idle receipt owner must not have a frame deadline.');
            $client->acknowledge($delivery->receipt);
            $this->assertNull($client->receive('jobs'));
            $client->send('jobs', 'same publisher session');
        });
    }

    public function testKeepaliveExtendsExistingReceiptAndOverflowDoesNotStopBroker(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker();
            $client = $this->connectClient();
            $other = $this->connectClient();
            $client->send('jobs', 'long handler');
            $delivery = $client->receive('jobs');
            $this->now += 1000;
            $deadline = $client->keepalive($delivery->receipt, 10_000);
            $this->assertSame($this->now + 10_000, $deadline);
            $this->assertSame($deadline, $client->keepalive($delivery->receipt));
            try {
                $other->keepalive($delivery->receipt);
                $this->fail('A foreign connection cannot renew.');
            } catch (\Ineersa\SqliteQueue\Exception\ReceiptOwnerMismatchException) {
                $this->addToAssertionCount(1);
            }
            $overflowClient = $this->connectClient();
            $overflowClient->send('overflow', 'invalid duration');
            $overflowDelivery = $overflowClient->receive('overflow');
            try {
                $overflowClient->keepalive($overflowDelivery->receipt, \PHP_INT_MAX);
                $this->fail('Overflow must fail as application validation.');
            } catch (\Ineersa\SqliteQueue\Protocol\ProtocolException $error) {
                $this->assertSame(ErrorCode::InvalidRequest, $error->errorCode);
                $this->assertFalse($this->brokerFuture->isComplete());
            }
            $this->now = $delivery->reservedUntil;
            $this->assertFalse($other->wait('jobs', 0));
            $this->assertNull($other->receive('jobs'));
            $client->acknowledge($delivery->receipt);
            $this->assertNull($other->receive('jobs'));
        });
    }

    public static function incompleteRequests(): iterable
    {
        yield 'handshake has no first byte' => [false, 0, self::HANDSHAKE_READ_TIMEOUT_SECONDS];
        yield 'first prefix byte starts deadline' => [true, 1, self::FRAME_READ_TIMEOUT_SECONDS];
        yield 'full prefix without control starts deadline' => [true, Limits::LENGTH_PREFIX_BYTES, self::FRAME_READ_TIMEOUT_SECONDS];
        yield 'payload remains bounded' => [true, -1, self::FRAME_READ_TIMEOUT_SECONDS];
    }

    #[DataProvider('incompleteRequests')]
    public function testIncompleteRequestsRetainTheirReadDeadline(bool $established, int $bytes, int $seconds): void
    {
        $this->runAsync(function () use ($established, $bytes, $seconds): void {
            $this->startBroker();
            $peer = $this->rawPeer();
            if ($established) {
                Frame::write($peer, (new Frame(['v' => Frame::VERSION, 'id' => 0, 'op' => 'hello']))->encode(), new TimeoutCancellation(self::SHUTDOWN_BOUND_SECONDS));
                $this->assertNotNull(Frame::read($peer, new TimeoutCancellation(self::SHUTDOWN_BOUND_SECONDS)));
                $this->turn();
                $this->assertSame([], $this->readTimeoutTimers(self::FRAME_READ_TIMEOUT_SECONDS));
                $frame = (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'send', 'queue' => 'jobs'], 'payload'))->encode();
                $peer->write(substr($frame, 0, $bytes));
            }
            $deadline = microtime(true) + self::SHUTDOWN_BOUND_SECONDS;
            do {
                $timers = $this->readTimeoutTimers($seconds);
                if ([] !== $timers) {
                    break;
                }
                $this->turn();
            } while (microtime(true) < $deadline);
            $this->assertCount(1, $timers);
            $timer = array_key_first($timers);
            EventLoop::disable($timer);
            $this->fireNotifierTimer($timer);
            $this->assertNull(Frame::read($peer, new TimeoutCancellation(self::SHUTDOWN_BOUND_SECONDS)));
            $this->connectClient()->send('jobs', 'unrelated client remains usable');
        });
    }

    public function testConfiguredConnectionLimitAdmitsRaisedCapacityAndRejectsExcess(): void
    {
        $this->runAsync(function (): void {
            $limits = new ProtocolLimits(maxPayload: Limits::MAX_PAYLOAD, maxConnections: 80);
            $this->startBroker(limits: $limits);
            $admitted = [];
            for ($i = 0; $i < 80; ++$i) {
                $admitted[] = $this->connectClient();
            }
            $this->assertCount(80, $admitted);
            try {
                Client::connect($this->endpoint, 5);
                $this->fail('A broker beyond its configured connection bound must refuse the handshake.');
            } catch (TransportException) {
            }
            $first = $this->clients[0];
            $id = $first->send('jobs', 'still accepted');
            $delivery = $first->receive('jobs');
            $this->assertNotNull($delivery);
            $this->assertSame($id, $delivery->id);
            $first->acknowledge($delivery->receipt);
        });
    }

    public function testConfiguredPayloadRoundTripsMultiMegabyteBodyAndHeaders(): void
    {
        $this->runAsync(function (): void {
            $limits = new ProtocolLimits(maxPayload: 3_000_000, maxConnections: Limits::MAX_CONNECTIONS);
            $this->startBroker(limits: $limits);
            $client = $this->connectClient();
            $this->assertSame(3_000_000, $client->protocolLimits()->maxPayload);
            $body = str_repeat("\x00\xff", 1_200_000); // 2_400_000 bytes
            $headers = str_repeat('h', 500_000);
            $this->assertSame(2_900_000, \strlen($body) + \strlen($headers));
            $id = $client->send('jobs', $body, $headers);
            $delivery = $client->receive('jobs');
            $this->assertNotNull($delivery);
            $this->assertSame($id, $delivery->id);
            $this->assertSame($body, $delivery->body);
            $this->assertSame($headers, $delivery->headers);
            $client->acknowledge($delivery->receipt);
            $this->assertNull($client->receive('jobs'));
        });
    }

    public function testConfiguredBrokerRejectsOversizedLengthPrefixBeforeContent(): void
    {
        $this->runAsync(function (): void {
            $limits = new ProtocolLimits(maxPayload: 1_000, maxConnections: Limits::MAX_CONNECTIONS);
            $this->startBroker(limits: $limits);
            $peer = $this->rawPeer();
            Frame::write($peer, (new Frame(['v' => Frame::VERSION, 'id' => 0, 'op' => 'hello']))->encode($limits), new TimeoutCancellation(5));
            $hello = Frame::read($peer, new TimeoutCancellation(5), $limits);
            $this->assertNotNull($hello);
            // 1_000 payload => maxFrame = 1_000 + 4 + 8192 + 380 = 9576. Send a malicious larger prefix.
            $peer->write(pack('N', $limits->maxFrame + 1));
            $reply = Frame::read($peer, new TimeoutCancellation(5), $limits);
            $this->assertNotNull($reply);
            $this->assertFalse($reply->control['ok'] ?? true);
            $this->assertSame(ErrorCode::FrameTooLarge->value, $reply->control['error']['code'] ?? null);
            $this->assertNull(Frame::read($peer, new TimeoutCancellation(5), $limits));
        });
    }

    public function testConnectionLimitRejectsExtraClientAndKeepsAdmittedClientsWorking(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker();
            $admitted = [];
            for ($i = 0; $i < Broker::MAX_CONNECTIONS; ++$i) {
                $admitted[] = $this->connectClient();
            }
            $this->assertCount(Broker::MAX_CONNECTIONS, $admitted);

            try {
                Client::connect($this->endpoint, 5);
                $this->fail('A broker beyond its connection bound must refuse the handshake.');
            } catch (TransportException) {
            }

            $first = $this->clients[0];
            $id = $first->send('jobs', 'still accepted');
            $delivery = $first->receive('jobs');
            $this->assertNotNull($delivery);
            $this->assertSame($id, $delivery->id);
            $this->assertSame('still accepted', $delivery->body);
            $first->acknowledge($delivery->receipt);
            $this->assertNull($first->receive('jobs'));
        });
    }

    public function testSlowRawPeerDoesNotBlockStorageOrOtherClients(): void
    {
        $this->runAsync(function (): void {
            $gate = new WriteGate();
            // Gate every accepted socket. Only oversized response frames enter the barrier;
            // unrelated clients keep using small confirmations that stay ungated.
            $this->startBrokerWithGatedServer($gate, Frame::MAX_PAYLOAD);
            $publisher = $this->connectClient();
            $publisher->send('jobs', str_repeat('p', Frame::MAX_PAYLOAD));

            $peer = $this->rawPeer();
            try {
                Frame::write($peer, (new Frame(['v' => Frame::VERSION, 'id' => 0, 'op' => 'hello']))->encode(), new TimeoutCancellation(5));
                $this->assertNotNull(Frame::read($peer, new TimeoutCancellation(5)));
                Frame::write($peer, (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'receive', 'queue' => 'jobs']))->encode(), new TimeoutCancellation(5));

                $bytes = $gate->entered()->await(new TimeoutCancellation(self::SHUTDOWN_BOUND_SECONDS));
                $this->assertGreaterThan(Frame::MAX_PAYLOAD, $bytes, 'The gated write must be the oversized receive reply.');
                $this->assertFalse($gate->isReleased(), 'Production write timeout must not release the test gate.');

                $other = $this->connectClient();
                $id = $other->send('jobs', 'unrelated');
                $delivery = $other->receive('jobs');
                $this->assertNotNull($delivery);
                $this->assertSame($id, $delivery->id);
                $this->assertSame('unrelated', $delivery->body);
                $other->acknowledge($delivery->receipt);
                $this->assertFalse($gate->isReleased(), 'Unrelated clients must finish while the gated reply is still pending.');
            } finally {
                $gate->release();
                $peer->close();
            }
        });
    }

    public static function lostConfirmationOperations(): iterable
    {
        yield 'send' => [false];
        yield 'claim' => [true];
    }

    #[DataProvider('lostConfirmationOperations')]
    public function testCommittedMutationSurvivesLostReply(bool $claim): void
    {
        $this->runAsync(function () use ($claim): void {
            $gate = new WriteGate();
            $this->startBrokerWithGatedServer($gate, 0, true);
            $database = new \SQLite3($this->database->path());
            if ($claim) {
                $this->assertTrue($database->exec("INSERT INTO queue_messages (queue, available_at) VALUES ('jobs', ".$this->now.')'));
                $this->assertTrue($database->exec("INSERT INTO queue_payloads (id, body, headers) VALUES (last_insert_rowid(), x'7061796c6f6164', x'')"));
            }
            $client = $this->connectClient();
            $cancel = new DeferredCancellation();
            $mutation = async(static fn () => $claim ? $client->receive('jobs', $cancel->getCancellation()) : $client->send('jobs', 'payload', cancellation: $cancel->getCancellation()));
            try {
                $gate->entered()->await(new TimeoutCancellation(5));
                $this->assertFalse($mutation->isComplete());
                $this->assertSame(1, $database->querySingle('SELECT count(*) FROM queue_messages'));
                $expiry = $database->querySingle('SELECT reserved_until FROM queue_messages');
                $this->assertSame($claim ? $this->now + Queue::DEFAULT_VISIBILITY_TIMEOUT_MILLISECONDS : null, $expiry);
                $cancel->cancel();
                try {
                    $mutation->await(new TimeoutCancellation(5));
                    $this->fail('Lost reply must not confirm the mutation.');
                } catch (TransportException) {
                }
            } finally {
                $gate->release();
                $database->close();
            }
            $replacement = $this->connectClient();
            if ($claim) {
                $this->assertNull($replacement->receive('jobs'));
                $this->setNow((int) $expiry);
            }
            $delivery = $replacement->receive('jobs');
            $this->assertSame('payload', $delivery->body);
            $replacement->acknowledge($delivery->receipt);
            $this->assertNull($replacement->receive('jobs'));
            $this->expectException(TransportException::class);
            $client->send('jobs', 'must not replay');
        });
    }

    public function testGatedWriterNeedsExplicitReleaseAfterSocketClose(): void
    {
        $this->runAsync(function (): void {
            [$inner, $peer] = \Amp\Socket\createSocketPair();
            $gate = new WriteGate();
            $socket = new Fixtures\GatingSocket($inner, $gate, 0);
            $writing = async(static fn () => $socket->write('blocked'));
            try {
                $this->assertSame(7, $gate->entered()->await(new TimeoutCancellation(10)));
                $socket->close(); // The same action taken by production write cancellation.
                $this->assertFalse($gate->isReleased());
                $this->assertFalse($writing->isComplete());
                $gate->release();
                try {
                    $writing->await(new TimeoutCancellation(10));
                    $this->fail('A released write must observe the closed socket.');
                } catch (\Amp\ByteStream\ClosedException $error) {
                    $this->assertSame('Gated write released after the socket closed.', $error->getMessage());
                }
            } finally {
                $gate->release();
                $writing->ignore();
                $socket->close();
                $peer->close();
            }
        });
    }

    public function testVisibilityExpiryAndReceiptFencingWithControlledClock(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker(50, fn (): int => $this->now);
            $owner = $this->connectClient();
            $start = $this->now;
            $id = $owner->send('jobs', 'payload', delay: 100);
            $this->assertNull($owner->receive('jobs'), 'A delayed message must not be claimable before its deadline.');

            $this->setNow($start + 25);
            $this->assertNull($owner->receive('jobs'), 'A restarted broker must still observe the persisted deadline.');
            $this->restartBroker(50, fn (): int => $this->now);
            $owner = $this->connectClient();

            $this->setNow($start + 100);
            $delivery = $owner->receive('jobs');
            $this->assertNotNull($delivery);
            $this->assertSame($id, $delivery->id);
            $this->assertSame('payload', $delivery->body);
            $this->assertSame($start + 100, $delivery->availableAt);

            $other = $this->connectClient();
            try {
                $other->acknowledge($delivery->receipt);
                $this->fail('A receipt must not settle through a foreign client session.');
            } catch (InvalidReceiptException) {
            }

            $owner->close();
            $this->setNow($delivery->reservedUntil);
            $redelivered = $other->receive('jobs');
            $this->assertNotNull($redelivered);
            $this->assertSame('payload', $redelivered->body);
            $this->assertNotSame($delivery->receipt, $redelivered->receipt);

            try {
                $other->acknowledge($delivery->receipt);
                $this->fail('A superseded receipt must not settle the new reservation.');
            } catch (InvalidReceiptException) {
            }
            $other->acknowledge($redelivered->receipt);
            $this->assertNull($other->receive('jobs'));
        });
    }

    #[DataProviderExternal(ClientTest::class, 'receiptRejections')]
    public function testSpecificReceiptRejectionsPreserveTheSession(ErrorCode $code, InvalidReceiptException $expected): void
    {
        $this->runAsync(function () use ($code, $expected): void {
            $this->startBroker(50, fn (): int => $this->now);
            $owner = $this->connectClient();
            $owner->send('jobs', 'reserved');
            $delivery = $owner->receive('jobs');
            $this->assertNotNull($delivery);
            $actor = $owner;
            $receipt = $delivery->receipt;
            switch ($code) {
                case ErrorCode::MalformedReceipt:
                    $receipt = 'malformed';
                    break;
                case ErrorCode::NoActiveReservation:
                    $owner->acknowledge($receipt);
                    break;
                case ErrorCode::ReceiptOwnerMismatch:
                    $actor = $this->connectClient();
                    break;
                case ErrorCode::ReceiptEpochMismatch:
                    // Change only the persisted epoch so the current connection still owns the row.
                    $database = new \SQLite3($this->database->path());
                    try {
                        $this->assertTrue($database->exec("UPDATE queue_messages SET broker_epoch = 'previous-epoch'"));
                    } finally {
                        $database->close();
                    }
                    break;
                case ErrorCode::ReceiptTokenMismatch:
                    [$id, $token] = explode(':', $receipt);
                    $receipt = $id.':'.('0' === $token[0] ? '1' : '0').substr($token, 1);
                    break;
                case ErrorCode::ExpiredReceipt:
                    $this->setNow($delivery->reservedUntil);
                    break;
                default:
                    $this->fail('Expected a receipt error code.');
            }
            foreach ([$actor->acknowledge(...), $actor->reject(...)] as $settle) {
                try {
                    $settle($receipt);
                    $this->fail('The broker accepted an invalid receipt.');
                } catch (InvalidReceiptException $error) {
                    $this->assertSame($expected::class, $error::class);
                    $this->assertSame($expected->getMessage(), $error->getMessage());
                }
            }
            $id = $actor->send('other', 'still usable');
            $next = $actor->receive('other');
            $this->assertNotNull($next);
            $this->assertSame($id, $next->id);
            $actor->acknowledge($next->receipt);
        });
    }

    public function testShutdownDuringClaimDoesNotTreatContextCancellationAsStorageFailure(): void
    {
        $this->runAsync(function (): void {
            // Gate the oversized reply after commit so shutdown
            // observes a dispatched claim without a parent-side mid-transaction pause.
            $gate = new WriteGate();
            $this->startBrokerWithGatedServer($gate, Frame::MAX_PAYLOAD);
            $client = $this->connectClient();
            $payload = str_repeat('r', Frame::MAX_PAYLOAD);
            $client->send('jobs', $payload);
            $receiving = async(static fn () => $client->receive('jobs'));
            try {
                $gate->entered()->await(new TimeoutCancellation(10));
                $this->broker->stop();
            } finally {
                $gate->release();
            }
            try {
                $receiving->await(new TimeoutCancellation(10));
                $this->fail('Shutdown must invalidate the in-flight client exchange.');
            } catch (TransportException) {
                $this->assertSame(0, $this->brokerFuture->await(new TimeoutCancellation(10)));
            }
            $database = new \SQLite3($this->database->path());
            try {
                $this->assertSame($this->now + Queue::DEFAULT_VISIBILITY_TIMEOUT_MILLISECONDS, $database->querySingle('SELECT reserved_until FROM queue_messages'));
            } finally {
                $database->close();
            }
        });
    }

    public function testIdleWaitWakesOnCommittedImmediateSend(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker(clock: fn (): int => $this->now);
            $waiter = $this->connectClient();
            $publisher = $this->connectClient();
            $waiting = async(static fn (): bool => $waiter->wait('jobs', 5_000));
            $this->awaitNotifierWaiters(1);
            $publisher->send('jobs', 'wake');
            $this->assertTrue($waiting->await(new TimeoutCancellation(5)));
            $delivery = $waiter->receive('jobs');
            $this->assertNotNull($delivery);
            $this->assertSame('wake', $delivery->body);
            $waiter->acknowledge($delivery->receipt);
        });
    }

    public function testIdleWaitAnyWakesOnEitherSelectedQueue(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker(clock: fn (): int => $this->now);
            $waiter = $this->connectClient();
            $publisher = $this->connectClient();
            $waiting = async(static fn (): bool => $waiter->waitAny(['jobs', 'other'], 5_000));
            $this->awaitNotifierWaiters(2);
            $publisher->send('other', 'wake other');
            $this->assertTrue($waiting->await(new TimeoutCancellation(5)));
            $this->assertNull($waiter->receive('jobs'));
            $delivery = $waiter->receive('other');
            $this->assertNotNull($delivery);
            $this->assertSame('wake other', $delivery->body);
            $waiter->acknowledge($delivery->receipt);
            $this->awaitNotifierWaiters(0);
        });
    }

    public function testEmptyReceiveThenWaitCannotMissALaterCommittedSend(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker(clock: fn (): int => $this->now);
            $waiter = $this->connectClient();
            $publisher = $this->connectClient();
            $this->assertNull($waiter->receive('jobs'));
            $waiting = async(static fn (): bool => $waiter->wait('jobs', 5_000));
            $this->awaitNotifierWaiters(1);
            $publisher->send('jobs', 'after empty receive');
            $this->assertTrue($waiting->await(new TimeoutCancellation(5)));
            $delivery = $waiter->receive('jobs');
            $this->assertNotNull($delivery);
            $this->assertSame('after empty receive', $delivery->body);
            $waiter->acknowledge($delivery->receipt);
        });
    }

    public function testDelayedAndVisibilityWaitsWakeWithoutAnotherPublication(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker(50, fn (): int => $this->now);
            $client = $this->connectClient();
            $client->send('jobs', 'later', delay: 100);
            $waiting = async(static fn (): bool => $client->wait('jobs', 5_000));
            $timerId = $this->awaitNotifierDeadline($this->now + 100);
            $this->setNow($this->now + 100);
            $this->fireNotifierTimer($timerId);
            $this->assertTrue($waiting->await(new TimeoutCancellation(5)));
            $delivery = $client->receive('jobs');
            $this->assertNotNull($delivery);
            $client->acknowledge($delivery->receipt);

            $client->send('jobs', 'claimed');
            $reserved = $client->receive('jobs');
            $this->assertNotNull($reserved);
            $waiting = async(static fn (): bool => $client->wait('jobs', 5_000));
            $timerId = $this->awaitNotifierDeadline($reserved->reservedUntil);
            $this->setNow($reserved->reservedUntil);
            $this->fireNotifierTimer($timerId);
            $this->assertTrue($waiting->await(new TimeoutCancellation(5)));
            $redelivery = $client->receive('jobs');
            $this->assertNotNull($redelivery);
            $this->assertNotSame($reserved->receipt, $redelivery->receipt);
            $client->acknowledge($redelivery->receipt);
        });
    }

    public function testEarlierDeadlineReschedulesAndCrossQueueWaitsRemainIndependent(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker(clock: fn (): int => $this->now);
            $jobs = $this->connectClient();
            $other = $this->connectClient();
            $publisher = $this->connectClient();
            $publisher->send('jobs', 'late', delay: 500);
            $waitingJobs = async(static fn (): bool => $jobs->wait('jobs', 5_000));
            $this->awaitNotifierDeadline($this->now + 500);
            $waitingOther = async(static fn (): bool => $other->wait('other', 5_000));
            $this->awaitNotifierWaiters(2);
            $publisher->send('jobs', 'earlier', delay: 50);
            $timerId = $this->awaitNotifierDeadline($this->now + 50);
            $this->setNow($this->now + 50);
            $this->fireNotifierTimer($timerId);
            $this->assertTrue($waitingJobs->await(new TimeoutCancellation(5)));
            $this->assertFalse($waitingOther->isComplete());
            $publisher->send('other', 'ready');
            $this->assertTrue($waitingOther->await(new TimeoutCancellation(5)));
        });
    }

    public function testMultipleWaitersClaimExclusivelyAfterWake(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker(clock: fn (): int => $this->now);
            $first = $this->connectClient();
            $second = $this->connectClient();
            $waitingFirst = async(static fn (): bool => $first->wait('jobs', 5_000));
            $waitingSecond = async(static fn (): bool => $second->wait('jobs', 5_000));
            $this->awaitNotifierWaiters(2);
            $publisher = $this->connectClient();
            $publisher->send('jobs', 'one');
            $this->assertTrue($waitingFirst->await(new TimeoutCancellation(5)));
            $this->assertTrue($waitingSecond->await(new TimeoutCancellation(5)));
            $firstClaim = async(static fn () => $first->receive('jobs'));
            $secondClaim = async(static fn () => $second->receive('jobs'));
            $a = $firstClaim->await(new TimeoutCancellation(5));
            $b = $secondClaim->await(new TimeoutCancellation(5));
            $this->assertTrue((null === $a) !== (null === $b));
            $winner = $a ?? $b;
            $this->assertNotNull($winner);
            (null === $a ? $second : $first)->acknowledge($winner->receipt);
            $this->assertNull((null === $a ? $first : $second)->receive('jobs'));
        });
    }

    public function testZeroWaitTimeoutAndReuseRemainValid(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker(clock: fn (): int => $this->now);
            $client = $this->connectClient();
            $this->assertFalse($client->wait('jobs', 0));
            $waiting = async(static fn (): bool => $client->wait('jobs', 5_000));
            $timeoutId = $this->awaitNotifierWaitTimeout();
            $this->fireNotifierTimer($timeoutId);
            $this->assertFalse($waiting->await(new TimeoutCancellation(5)));
            $client->send('jobs', 'ready');
            $this->assertTrue($client->wait('jobs', 0));
            $delivery = $client->receive('jobs');
            $this->assertNotNull($delivery);
            $client->acknowledge($delivery->receipt);
        });
    }

    public function testWaitDisconnectCancelsPromptlyWithoutConsumingPeerBytesOnHealthyTimeout(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker(clock: fn (): int => $this->now);
            $peer = $this->rawPeer();
            Frame::write($peer, (new Frame(['v' => Frame::VERSION, 'id' => 0, 'op' => 'hello']))->encode(), new TimeoutCancellation(5));
            $this->assertNotNull(Frame::read($peer, new TimeoutCancellation(5)));
            Frame::write($peer, (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'wait', 'queue' => 'jobs', 'wait_ms' => 5_000]))->encode(), new TimeoutCancellation(5));
            $this->awaitNotifierWaiters(1);
            $peer->close();
            $this->assertNull(Frame::read($peer, new TimeoutCancellation(5)));
            $this->awaitNotifierWaiters(0);

            $client = $this->connectClient();
            $waiting = async(static fn (): bool => $client->wait('jobs', 5_000));
            $timeoutId = $this->awaitNotifierWaitTimeout();
            $this->fireNotifierTimer($timeoutId);
            $this->assertFalse($waiting->await(new TimeoutCancellation(5)));
            $client->send('jobs', 'still usable');
            $delivery = $client->receive('jobs');
            $this->assertNotNull($delivery);
            $client->acknowledge($delivery->receipt);
        });
    }

    public function testPipelinedBytesDuringWaitProduceAnExplicitProtocolError(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker(clock: fn (): int => $this->now);
            $peer = $this->rawPeer();
            Frame::write($peer, (new Frame(['v' => Frame::VERSION, 'id' => 0, 'op' => 'hello']))->encode(), new TimeoutCancellation(5));
            $this->assertNotNull(Frame::read($peer, new TimeoutCancellation(5)));
            Frame::write($peer, (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'wait', 'queue' => 'jobs', 'wait_ms' => 5_000]))->encode(), new TimeoutCancellation(5));
            $this->awaitNotifierWaiters(1);
            Frame::write($peer, (new Frame(['v' => Frame::VERSION, 'id' => 2, 'op' => 'receive', 'queue' => 'jobs']))->encode(), new TimeoutCancellation(5));
            $reply = Frame::read($peer, new TimeoutCancellation(5));
            $this->assertNotNull($reply);
            $this->assertSame(1, $reply->control['id']);
            $this->assertSame(ErrorCode::InvalidRequest->value, $reply->control['error']['code']);
            $this->assertNull(Frame::read($peer, new TimeoutCancellation(5)));
            $this->awaitNotifierWaiters(0);
            $this->assertFalse($this->connectClient()->wait('jobs', 0));
        });
    }

    public function testWaitShutdownCancelsOutstandingWaits(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker(clock: fn (): int => $this->now);
            $client = $this->connectClient();
            $waiting = async(static fn (): bool => $client->wait('jobs', 5_000));
            $this->awaitNotifierWaiters(1);
            $this->broker->stop();
            try {
                $waiting->await(new TimeoutCancellation(5));
                $this->fail('Shutdown must invalidate an outstanding WAIT.');
            } catch (TransportException) {
                $this->addToAssertionCount(1);
            }
            $this->assertSame(0, $this->brokerFuture->await(new TimeoutCancellation(10)));
            $this->brokerFuture = null;
            $this->broker = null;
        });
    }

    public function testNumericQueueWaitShutdownLeavesLiteralQueueIdentity(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker(clock: fn (): int => $this->now);
            $client = $this->connectClient();
            $id = $client->send('1', 'numeric-queue', delay: 1_000);
            $waiting = async(static fn (): bool => $client->wait('1', 5_000));
            $this->awaitNotifierWaiters(1);
            $timerId = $this->awaitNotifierDeadline($this->now + 1_000);
            $this->assertFalse(EventLoop::isEnabled($timerId));
            $this->broker->stop();
            try {
                $waiting->await(new TimeoutCancellation(5));
                $this->fail('Shutdown must invalidate a numeric-queue WAIT.');
            } catch (TransportException) {
                $this->addToAssertionCount(1);
            }
            $this->awaitNotifierWaiters(0);
            $this->assertSame(0, $this->brokerFuture->await(new TimeoutCancellation(10)));
            $this->brokerFuture = null;
            $this->broker = null;
            $database = new \SQLite3($this->database->path());
            try {
                $queue = $database->querySingle('SELECT queue FROM queue_messages WHERE id = '.(int) $id);
                $this->assertSame('1', $queue);
                $this->assertSame(0, $database->querySingle("SELECT count(*) FROM queue_messages WHERE queue = '01'"));
            } finally {
                $database->close();
            }
        });
    }

    public static function malformedTraffic(): iterable
    {
        yield 'version 2 request' => ['version 2 request', 'unsupported_protocol_version'];
        yield 'missing version' => ['missing version', 'unsupported_protocol_version'];
        yield 'out of sequence request id' => ['out of sequence request id', 'invalid_request'];
        yield 'non-integer request id' => ['non-integer request id', 'invalid_request'];
        yield 'oversized length prefix' => ['oversized length prefix', 'frame_too_large'];
        yield 'unknown operation' => ['unknown operation', 'invalid_request'];
        yield 'missing operation' => ['missing operation', 'invalid_request'];
        yield 'non-string operation' => ['non-string operation', 'invalid_request'];
        yield 'unsupported control field' => ['unsupported control field', 'invalid_request'];
        yield 'wait with body' => ['wait with body', 'invalid_request'];
        yield 'negative wait' => ['negative wait', 'invalid_request'];
        yield 'oversized wait' => ['oversized wait', 'invalid_request'];
        yield 'string wait' => ['string wait', 'invalid_request'];
        yield 'missing wait_ms' => ['missing wait_ms', 'invalid_request'];
        yield 'wait_any empty queues' => ['wait_any empty queues', 'invalid_request'];
        yield 'wait_any duplicate queues' => ['wait_any duplicate queues', 'invalid_request'];
        yield 'wait_any oversized list' => ['wait_any oversized list', 'invalid_request'];
        yield 'wait_any missing queues' => ['wait_any missing queues', 'invalid_request'];
        yield 'extra field on send' => ['extra field on send', 'invalid_request'];
        yield 'receive with body' => ['receive with body', 'invalid_request'];
        yield 'acknowledge with headers' => ['acknowledge with headers', 'invalid_request'];
        yield 'missing delay' => ['missing delay', 'invalid_request'];
        yield 'negative delay' => ['negative delay', 'invalid_request'];
        yield 'string delay' => ['string delay', 'invalid_request'];
        yield 'missing receipt' => ['missing receipt', 'invalid_request'];
        yield 'non-string receipt' => ['non-string receipt', 'invalid_request'];
        yield 'negative keepalive' => ['negative keepalive', 'invalid_request'];
        yield 'string keepalive' => ['string keepalive', 'invalid_request'];
        yield 'missing keepalive duration' => ['missing keepalive duration', 'invalid_request'];
        yield 'keepalive body' => ['keepalive body', 'invalid_request'];
        yield 'keepalive headers' => ['keepalive headers', 'invalid_request'];
        yield 'keepalive missing receipt' => ['keepalive missing receipt', 'invalid_request'];
        yield 'keepalive non-string receipt' => ['keepalive non-string receipt', 'invalid_request'];
    }

    #[DataProvider('malformedTraffic')]
    public function testMalformedTrafficFailsExplicitlyAndEndsOnlyThatSession(string $traffic, string $expectedCode): void
    {
        $this->runAsync(function () use ($traffic, $expectedCode): void {
            $this->startBroker();
            $healthy = $this->connectClient();
            $id = $healthy->send('jobs', 'before malformed peer');

            $peer = $this->rawPeer();
            Frame::write($peer, (new Frame(['v' => Frame::VERSION, 'id' => 0, 'op' => 'hello']))->encode(), new TimeoutCancellation(5));
            $this->assertNotNull(Frame::read($peer, new TimeoutCancellation(5)), 'The raw peer must complete its handshake.');

            $bytes = match ($traffic) {
                'version 2 request' => (new Frame(['v' => 2, 'id' => 1, 'op' => 'receive', 'queue' => 'jobs']))->encode(),
                'missing version' => (new Frame(['id' => 1, 'op' => 'receive', 'queue' => 'jobs']))->encode(),
                'out of sequence request id' => (new Frame(['v' => Frame::VERSION, 'id' => 2, 'op' => 'receive', 'queue' => 'jobs']))->encode(),
                'non-integer request id' => (new Frame(['v' => Frame::VERSION, 'id' => '1', 'op' => 'receive', 'queue' => 'jobs']))->encode(),
                'oversized length prefix' => pack('N', Frame::MAX_FRAME + 1),
                'unknown operation' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'frobnicate']))->encode(),
                'missing operation' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'queue' => 'jobs']))->encode(),
                'non-string operation' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 5, 'queue' => 'jobs']))->encode(),
                'unsupported control field' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'receive', 'queue' => 'jobs', 'wait_ms' => 10]))->encode(),
                'wait with body' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'wait', 'queue' => 'jobs', 'wait_ms' => 0], 'body'))->encode(),
                'negative wait' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'wait', 'queue' => 'jobs', 'wait_ms' => -1]))->encode(),
                'oversized wait' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'wait', 'queue' => 'jobs', 'wait_ms' => Limits::MAX_WAIT_MILLISECONDS + 1]))->encode(),
                'string wait' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'wait', 'queue' => 'jobs', 'wait_ms' => '5']))->encode(),
                'missing wait_ms' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'wait', 'queue' => 'jobs']))->encode(),
                'wait_any empty queues' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'wait_any', 'queues' => [], 'wait_ms' => 0]))->encode(),
                'wait_any duplicate queues' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'wait_any', 'queues' => ['jobs', 'jobs'], 'wait_ms' => 0]))->encode(),
                'wait_any oversized list' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'wait_any', 'queues' => array_map(static fn (int $i): string => 'q'.$i, range(1, Limits::MAX_WAIT_QUEUES + 1)), 'wait_ms' => 0]))->encode(),
                'wait_any missing queues' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'wait_any', 'wait_ms' => 0]))->encode(),
                'extra field on send' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'send', 'queue' => 'jobs', 'delay' => 0, 'receipt' => 'x']))->encode(),
                'receive with body' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'receive', 'queue' => 'jobs'], 'body'))->encode(),
                'acknowledge with headers' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'acknowledge', 'receipt' => 'r'], '', 'h'))->encode(),
                'missing delay' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'send', 'queue' => 'jobs']))->encode(),
                'negative delay' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'send', 'queue' => 'jobs', 'delay' => -1]))->encode(),
                'string delay' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'send', 'queue' => 'jobs', 'delay' => '5']))->encode(),
                'missing receipt' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'acknowledge']))->encode(),
                'non-string receipt' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'reject', 'receipt' => 7]))->encode(),
                'negative keepalive' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'keepalive', 'receipt' => 'r', 'keepalive_ms' => -1]))->encode(),
                'string keepalive' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'keepalive', 'receipt' => 'r', 'keepalive_ms' => '5']))->encode(),
                'missing keepalive duration' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'keepalive', 'receipt' => 'r']))->encode(),
                'keepalive body' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'keepalive', 'receipt' => 'r', 'keepalive_ms' => 0], 'body'))->encode(),
                'keepalive headers' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'keepalive', 'receipt' => 'r', 'keepalive_ms' => 0], '', 'headers'))->encode(),
                'keepalive missing receipt' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'keepalive', 'keepalive_ms' => 0]))->encode(),
                'keepalive non-string receipt' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'keepalive', 'receipt' => 7, 'keepalive_ms' => 0]))->encode(),
            };
            Frame::write($peer, $bytes, new TimeoutCancellation(5));

            $reply = Frame::read($peer, new TimeoutCancellation(5));
            $this->assertNotNull($reply, 'The broker must report a bounded protocol error.');
            $this->assertSame(1, $reply->control['id'] ?? null);
            $this->assertFalse($reply->control['ok'] ?? true);
            $this->assertSame($expectedCode, $reply->control['error']['code'] ?? null);
            $this->assertNull(Frame::read($peer, new TimeoutCancellation(5)), 'The broker must end the malformed session.');

            $delivery = $healthy->receive('jobs');
            $this->assertNotNull($delivery);
            $this->assertSame($id, $delivery->id);
            $this->assertSame('before malformed peer', $delivery->body);
            $healthy->acknowledge($delivery->receipt);
        });
    }

    public function testOverflowingDelayEndsOnlyTheInvalidSession(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker(clock: fn (): int => $this->now);
            $healthy = $this->connectClient();
            $peer = $this->rawPeer();
            Frame::write($peer, (new Frame(['v' => Frame::VERSION, 'id' => 0, 'op' => 'hello']))->encode(), new TimeoutCancellation(5));
            $this->assertNotNull(Frame::read($peer, new TimeoutCancellation(5)));
            Frame::write($peer, (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'send', 'queue' => 'jobs', 'delay' => \PHP_INT_MAX], 'must not publish'))->encode(), new TimeoutCancellation(5));

            $reply = Frame::read($peer, new TimeoutCancellation(5));
            $this->assertNotNull($reply);
            $this->assertSame(1, $reply->control['id']);
            $this->assertFalse($reply->control['ok']);
            $this->assertSame(ErrorCode::InvalidRequest->value, $reply->control['error']['code']);
            $this->assertNull(Frame::read($peer, new TimeoutCancellation(5)));

            $id = $healthy->send('jobs', 'healthy after overflow');
            $delivery = $healthy->receive('jobs');
            $this->assertNotNull($delivery);
            $this->assertSame($id, $delivery->id);
            $this->assertSame('healthy after overflow', $delivery->body);
            $healthy->acknowledge($delivery->receipt);
            $this->assertNull($healthy->receive('jobs'));
        });
    }

    public function testInvalidQueueNameKeepsSessionAndAdvancesSequence(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker();
            $client = $this->connectClient();
            try {
                $client->send('', 'bad queue');
                $this->fail('An invalid queue name must be rejected.');
            } catch (\InvalidArgumentException) {
            }
            try {
                $client->receive('also bad queue!');
                $this->fail('An invalid queue name must be rejected.');
            } catch (\InvalidArgumentException) {
            }
            try {
                $client->receive('-jobs');
                $this->fail('An invalid queue name must be rejected.');
            } catch (\InvalidArgumentException) {
            }
            // All rejections advanced the sequence: the session still works.
            $id = $client->send('jobs', 'good queue');
            $delivery = $client->receive('jobs');
            $this->assertNotNull($delivery);
            $this->assertSame($id, $delivery->id);
            $this->assertSame('good queue', $delivery->body);
            $client->acknowledge($delivery->receipt);
            $this->assertNull($client->receive('jobs'));
        });
    }

    /** @return iterable<string, array{string, int}> */
    public static function handshakeTraffic(): iterable
    {
        yield 'send before handshake' => ['send before handshake', 0];
        yield 'receive before handshake' => ['receive before handshake', 0];
        yield 'hello with body' => ['hello with body', 0];
        yield 'hello after handshake' => ['hello after handshake', 1];
    }

    #[DataProvider('handshakeTraffic')]
    public function testHandshakeOrderingFailsExplicitlyAndEndsOnlyThatSession(string $traffic, int $expectedId): void
    {
        $this->runAsync(function () use ($traffic, $expectedId): void {
            $this->startBroker();
            $healthy = $this->connectClient();
            $id = $healthy->send('jobs', 'before malformed peer');

            $peer = $this->rawPeer();
            if ('hello after handshake' === $traffic) {
                Frame::write($peer, (new Frame(['v' => Frame::VERSION, 'id' => 0, 'op' => 'hello']))->encode(), new TimeoutCancellation(5));
                $this->assertNotNull(Frame::read($peer, new TimeoutCancellation(5)), 'The raw peer must complete its handshake.');
            }
            $bytes = match ($traffic) {
                'send before handshake' => (new Frame(['v' => Frame::VERSION, 'id' => 0, 'op' => 'send', 'queue' => 'jobs', 'delay' => 0]))->encode(),
                'receive before handshake' => (new Frame(['v' => Frame::VERSION, 'id' => 0, 'op' => 'receive', 'queue' => 'jobs']))->encode(),
                'hello with body' => (new Frame(['v' => Frame::VERSION, 'id' => 0, 'op' => 'hello'], 'body'))->encode(),
                'hello after handshake' => (new Frame(['v' => Frame::VERSION, 'id' => 1, 'op' => 'hello']))->encode(),
            };
            Frame::write($peer, $bytes, new TimeoutCancellation(5));

            $reply = Frame::read($peer, new TimeoutCancellation(5));
            $this->assertNotNull($reply, 'The broker must report a bounded protocol error.');
            $this->assertSame($expectedId, $reply->control['id'] ?? null);
            $this->assertFalse($reply->control['ok'] ?? true);
            $this->assertSame('invalid_request', $reply->control['error']['code'] ?? null);
            $this->assertNull(Frame::read($peer, new TimeoutCancellation(5)), 'The broker must end the malformed session.');

            $delivery = $healthy->receive('jobs');
            $this->assertNotNull($delivery);
            $this->assertSame($id, $delivery->id);
            $this->assertSame('before malformed peer', $delivery->body);
            $healthy->acknowledge($delivery->receipt);
        });
    }

    public function testReadinessCallbackFailureReleasesOwnedTreeAndPreservesDatabase(): void
    {
        $this->runAsync(function (): void {
            $database = $this->database ?? throw new \LogicException('Missing test database.');
            $this->endpoint = $database->path('queue.sock');
            $during = null;
            $failure = new \RuntimeException('Readiness callback failure sentinel.');
            ClockFile::configure($this->database->path(), $this->now);
            $broker = (new BrokerFactory($database->path(), $this->endpoint, 5000, fn (): int => $this->now))->create();
            $future = async(static function () use ($broker, &$during, $failure): int {
                return $broker->run(static function (array $event) use (&$during, $failure): void {
                    $during = $event;
                    throw $failure;
                });
            });
            try {
                $future->await(new TimeoutCancellation(15));
                $this->fail('A failing readiness callback must fail broker startup.');
            } catch (\RuntimeException $error) {
                $this->assertSame($failure, $error);
            }
            $this->assertIsArray($during);
            $this->assertSame('fabpot', $during['storage_execution'] ?? null);
            $this->assertArrayNotHasKey('persistence_pid', $during);
            $this->assertFalse(file_exists($this->endpoint), 'Failed readiness must release the socket path.');
            $this->assertFileExists($database->path());

            $this->startBroker(5000, fn (): int => $this->now);
            $client = $this->connectClient();
            $id = $client->send('jobs', 'preserved after failed readiness');
            $delivery = $client->receive('jobs');
            $this->assertNotNull($delivery);
            $this->assertSame($id, $delivery->id);
            $this->assertSame('preserved after failed readiness', $delivery->body);
            $client->acknowledge($delivery->receipt);
        });
    }

    /**
     * The deadline must exist as soon as shutdown is requested, not once cleanup happens to reach
     * its finally: a serving loop that never resumes would otherwise have no armed deadline at all.
     */
    public function testFirstStopRequestArmsTheShutdownDeadlineBeforeCleanup(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker();
            $broker = $this->broker ?? throw new \LogicException('Missing test broker.');
            $future = $this->brokerFuture ?? throw new \LogicException('Missing broker future.');
            $this->assertNull($this->shutdownTimerId($broker));
            $broker->stop();

            $this->assertNotNull($this->shutdownTimerId($broker), 'The first stop request must arm the deadline before cleanup.');
            $this->assertFalse($future->isComplete(), 'The serving loop must still be suspended when the deadline is armed.');

            $this->assertSame(0, $future->await(new TimeoutCancellation(self::SHUTDOWN_BOUND_SECONDS)));
            $this->assertNull($this->shutdownTimerId($broker), 'Completed cleanup must disarm the deadline.');
            $this->assertFileDoesNotExist($this->endpoint);
        });
    }

    /** A repeated stop request, including the serving loop's own, shares the one deadline. */
    public function testRepeatedStopRequestsDoNotRearmTheShutdownDeadline(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker();
            $broker = $this->broker ?? throw new \LogicException('Missing test broker.');
            $future = $this->brokerFuture ?? throw new \LogicException('Missing broker future.');

            $broker->stop();
            $timer = $this->shutdownTimerId($broker);
            $this->assertNotNull($timer);
            $broker->stop();
            $broker->stop();

            $this->assertSame($timer, $this->shutdownTimerId($broker));
            $this->assertSame(0, $future->await(new TimeoutCancellation(self::SHUTDOWN_BOUND_SECONDS)));
            $this->assertNull($this->shutdownTimerId($broker));
        });
    }

    /**
     * Storage failure must stop the service under the shared budget instead of spending a separate
     * five-second write attempting to deliver a storage-failure error reply.
     */
    public function testStorageFailureStopsWithoutAPreBudgetErrorWrite(): void
    {
        $this->runAsync(function (): void {
            $this->startBroker();
            $broker = $this->broker ?? throw new \LogicException('Missing test broker.');
            $future = $this->brokerFuture ?? throw new \LogicException('Missing broker future.');
            $peer = $this->rawPeer();
            $peer->write((new Frame(['v' => 1, 'id' => 0, 'op' => 'hello']))->encode());
            $this->assertNotNull(Frame::read($peer, new TimeoutCancellation(10)));
            $storage = (new \ReflectionProperty(Broker::class, 'storage'))->getValue($broker);
            $this->assertInstanceOf(\Ineersa\SqliteQueue\Sqlite\SqliteQueueStorage::class, $storage);
            // Close the owning connection so the next local operation fails fatally.
            $storage->close();

            $peer->write((new Frame(['v' => 1, 'id' => 1, 'op' => 'send', 'queue' => 'jobs', 'delay' => 0], 'must fail'))->encode());
            $this->assertNull(Frame::read($peer, new TimeoutCancellation(10)), 'Fatal storage failure must close without writing an error frame.');
            $exit = $future->await(new TimeoutCancellation(self::SHUTDOWN_BOUND_SECONDS));

            $this->assertSame(1, $exit, 'Storage failure must fail the broker process.');
            $this->assertFileDoesNotExist($this->endpoint, 'Storage failure must release the endpoint.');
            // tearDown asserts a clean exit; this case already consumed the failed future.
            $this->broker = null;
            $this->brokerFuture = null;
        });
    }

    private function shutdownTimerId(Broker $broker): ?string
    {
        $timer = (new \ReflectionProperty(Broker::class, 'shutdownTimer'))->getValue($broker);
        $this->assertTrue(null === $timer || \is_string($timer));

        return $timer;
    }

    private function connectClient(float $timeout = 10): Client
    {
        $client = Client::connect($this->endpoint, $timeout);
        $this->clients[] = $client;

        return $client;
    }

    private function restartBroker(int $visibilityTimeout = 5000, ?\Closure $clock = null): void
    {
        $this->broker?->stop();
        if (null !== $this->brokerFuture) {
            $this->assertSame(0, $this->brokerFuture->await(new TimeoutCancellation(10)));
        }
        $this->broker = null;
        $this->brokerFuture = null;
        $this->startBroker($visibilityTimeout, $clock);
    }

    private function rawPeer(): Socket
    {
        $peer = connect('unix://'.$this->endpoint, cancellation: new TimeoutCancellation(5));
        $this->peers[] = $peer;

        return $peer;
    }

    /** Bounded wait for a kernel-reported process state; stops and signal delivery are not ordered. */
    private function waitForState(int $pid, string $expected): string
    {
        $deadline = microtime(true) + 5;
        do {
            $state = $this->processState($pid);
            if ($expected === $state) {
                return $state;
            }
            usleep(1000);
        } while (microtime(true) < $deadline);

        return $state;
    }

    private function processState(int $pid): string
    {
        $stat = @file_get_contents('/proc/'.$pid.'/stat');
        if (false === $stat) {
            return '';
        }
        $end = strrpos($stat, ')');

        return false === $end ? '' : substr($stat, $end + 2, 1);
    }

    private function runAsync(\Closure $operation): void
    {
        async($operation)->await();
    }

    private function awaitNotifierWaiters(int $count): void
    {
        $deadline = microtime(true) + 5;
        do {
            $notifier = (new \ReflectionProperty(Broker::class, 'notifier'))->getValue($this->broker);
            $waiters = (new \ReflectionProperty(QueueNotifier::class, 'waiters'))->getValue($notifier);
            $total = 0;
            foreach ($waiters as $list) {
                $total += \count($list);
            }
            if ($count === $total) {
                return;
            }
            $this->turn();
        } while (microtime(true) < $deadline);

        $this->fail('Expected '.$count.' notifier waiters.');
    }

    private function awaitNotifierDeadline(int $readyAt): string
    {
        $deadline = microtime(true) + 5;
        do {
            $notifier = (new \ReflectionProperty(Broker::class, 'notifier'))->getValue($this->broker);
            $watches = (new \ReflectionProperty(QueueNotifier::class, 'watches'))->getValue($notifier);
            foreach ($watches as $watch) {
                if (!$watch->querying && !$watch->dirty && $watch->timerReadyAt === $readyAt && null !== $watch->timerId) {
                    $timerId = $watch->timerId;
                    EventLoop::disable($timerId);

                    return $timerId;
                }
            }
            $this->turn();
        } while (microtime(true) < $deadline);

        $this->fail('Deadline timer was not scheduled at '.$readyAt.'.');
    }

    private function awaitNotifierWaitTimeout(): string
    {
        $deadline = microtime(true) + 5;
        do {
            $notifier = (new \ReflectionProperty(Broker::class, 'notifier'))->getValue($this->broker);
            $waiters = (new \ReflectionProperty(QueueNotifier::class, 'waiters'))->getValue($notifier);
            foreach ($waiters as $list) {
                foreach ($list as $waiter) {
                    if (null !== $waiter->timeoutId) {
                        $timeoutId = $waiter->timeoutId;
                        EventLoop::disable($timeoutId);

                        return $timeoutId;
                    }
                }
            }
            $this->turn();
        } while (microtime(true) < $deadline);

        $this->fail('Waiter timeout timer was not armed.');
    }

    /** @return array<string, TimerCallback> */
    private function readTimeoutTimers(int $seconds): array
    {
        $result = [];
        foreach ($this->loopCallbacks() as $id => $callback) {
            if (!$callback instanceof TimerCallback || $callback->interval !== (float) $seconds || !EventLoop::isEnabled($id)) {
                continue;
            }
            if ((new \ReflectionFunction($callback->closure))->getFileName() === (new \ReflectionClass(TimeoutCancellation::class))->getFileName()) {
                $result[$id] = $callback;
            }
        }

        return $result;
    }

    private function fireNotifierTimer(string $timerId): void
    {
        $callback = $this->loopCallbacks()[$timerId] ?? null;
        $this->assertInstanceOf(TimerCallback::class, $callback);
        EventLoop::cancel($timerId);
        ($callback->closure)($timerId);
        $this->turn();
    }

    /** @return array<string, object> */
    private function loopCallbacks(): array
    {
        $driver = EventLoop::getDriver();
        $callbacks = null;
        $reflection = new \ReflectionObject($driver);
        while (null !== $reflection) {
            if ($reflection->hasProperty('callbacks')) {
                $callbacks = $reflection->getProperty('callbacks')->getValue($driver);
                break;
            }
            $reflection = $reflection->getParentClass() ?: null;
        }
        $this->assertIsArray($callbacks);

        return $callbacks;
    }

    private function turn(): void
    {
        $suspension = EventLoop::getSuspension();
        $id = EventLoop::delay(0, static function () use ($suspension): void {
            $suspension->resume();
        });
        try {
            $suspension->suspend();
        } finally {
            EventLoop::cancel($id);
        }
    }

    private function setNow(int $value): void
    {
        $this->now = $value;
    }

    private function shortEndpoint(string $basename = 'q.sock'): string
    {
        // Worktree paths under the repository exceed the 100-byte Unix socket bound.
        $directory = '/tmp/sq-'.bin2hex(random_bytes(4));
        if (!mkdir($directory, 0700) && !is_dir($directory)) {
            throw new \RuntimeException('Cannot create short broker endpoint directory.');
        }
        $this->endpointDirectories[] = $directory;

        return $directory.'/'.$basename;
    }

    private function startBroker(int $visibilityTimeout = 5000, ?\Closure $clock = null, ?ProtocolLimits $limits = null): void
    {
        $database = $this->database ?? throw new \LogicException('Missing test database.');
        $this->endpoint = $this->shortEndpoint();
        ClockFile::configure($this->database->path(), $this->now);
        $limits ??= ProtocolLimits::defaults();
        $this->broker = (new BrokerFactory(
            $database->path(),
            $this->endpoint,
            $visibilityTimeout,
            $clock ?? (fn (): int => $this->now),
            workerOperation: ControlledQueueWorkerOperation::class,
            limits: $limits,
        ))->create();
        $ready = new DeferredFuture();
        $this->brokerFuture = async(fn (): int => $this->broker->run(static function (array $event) use ($ready): void {
            $ready->complete($event);
        }));
        $event = $ready->getFuture()->await(new TimeoutCancellation(15));
        $this->assertSame('ready', $event['event']);
        $this->assertSame('fabpot', $event['storage_execution']);
        $this->assertSame($limits->maxPayload, $event['max_payload']);
        $this->assertSame($limits->maxConnections, $event['max_connections']);
        $this->assertArrayNotHasKey('persistence_pid', $event);
    }

    /**
     * Rebuilds a factory-created broker with a gating server so one oversized response write
     * stays pending until WriteGate::release(). No production hooks.
     */
    private function startBrokerWithGatedServer(WriteGate $gate, int $thresholdBytes, bool $skipHello = false): void
    {
        $database = $this->database ?? throw new \LogicException('Missing test database.');
        $this->endpoint = $this->shortEndpoint();
        ClockFile::configure($this->database->path(), $this->now);
        $original = (new BrokerFactory(
            $database->path(),
            $this->endpoint,
            clock: fn (): int => $this->now,
            workerOperation: ControlledQueueWorkerOperation::class,
        ))->create();
        $constructor = (new \ReflectionClass(Broker::class))->getConstructor() ?? throw new \LogicException('Missing Broker constructor.');
        $arguments = [];
        foreach ($constructor->getParameters() as $parameter) {
            $arguments[] = (new \ReflectionProperty(Broker::class, $parameter->getName()))->getValue($original);
        }
        $arguments[0] = new GatingServerSocket($arguments[0], $gate, $thresholdBytes, $skipHello);
        $this->broker = (new \ReflectionClass(Broker::class))->newInstanceArgs($arguments);
        $ready = new DeferredFuture();
        $this->brokerFuture = async(fn (): int => $this->broker->run(static function (array $event) use ($ready): void {
            $ready->complete($event);
        }));
        $event = $ready->getFuture()->await(new TimeoutCancellation(15));
        $this->assertSame('ready', $event['event']);
    }
}
