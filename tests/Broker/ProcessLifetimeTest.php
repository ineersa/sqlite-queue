<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Tests\Broker;

use Amp\ByteStream\BufferedReader;
use Amp\Process\Process;
use Amp\TimeoutCancellation;
use PHPUnit\Framework\TestCase;
use Revolt\EventLoop;
use Revolt\EventLoop\Driver\TracingDriver;
use Revolt\EventLoop\Internal\AbstractDriver;
use Revolt\EventLoop\Internal\StreamCallback;

final class ProcessLifetimeTest extends TestCase
{
    /** Caps hung subprocesses; readiness and pipe writes determine ordering. */
    private const int SAFETY_TIMEOUT_SECONDS = 5;

    public function testCompletedProcessRetainsValidWatchersUntilReleasedBesideAnotherProcess(): void
    {
        $before = EventLoop::getIdentifiers();
        $first = $this->startGatedProcess();
        try {
            $first->getStdin()->write("release\n");
            $this->assertSame(0, $first->join(new TimeoutCancellation(self::SAFETY_TIMEOUT_SECONDS)));
        } finally {
            $first->getStdin()->close();
        }

        // amphp/process 2.1.0 closed its exit pipe but retained a disabled watcher.
        // Assert the lifetime invariant directly, without hoping the OS reuses a particular FD.
        $this->assertWatchedStreamsRemainOpen(array_diff(EventLoop::getIdentifiers(), $before));

        $second = $this->startGatedProcess();
        try {
            // Readiness ensures the second process and its I/O watchers are active before
            // releasing the completed process. Delayed GC must not invalidate newer watchers.
            unset($first);
            gc_collect_cycles();
            $second->getStdin()->write("release\n");
            $this->assertSame(0, $second->join(new TimeoutCancellation(self::SAFETY_TIMEOUT_SECONDS)));
            $this->assertWatchedStreamsRemainOpen(array_diff(EventLoop::getIdentifiers(), $before));
        } finally {
            $second->getStdin()->close();
        }
    }

    private function startGatedProcess(): Process
    {
        $process = Process::start([\PHP_BINARY, '-r', 'fwrite(STDOUT, "ready\n"); fgets(STDIN);']);
        try {
            $this->assertSame('ready', (new BufferedReader($process->getStdout()))->readUntil("\n", new TimeoutCancellation(self::SAFETY_TIMEOUT_SECONDS)));
        } catch (\Throwable $error) {
            // EOF releases the child without signalling a PID or leaving it waiting on input.
            $process->getStdin()->close();
            throw $error;
        }

        return $process;
    }

    /** @param array<array-key, string> $identifiers */
    private function assertWatchedStreamsRemainOpen(array $identifiers): void
    {
        $driver = EventLoop::getDriver();
        if ($driver instanceof TracingDriver) {
            $driver = (new \ReflectionProperty(TracingDriver::class, 'driver'))->getValue($driver);
        }
        $this->assertInstanceOf(AbstractDriver::class, $driver);
        $callbacks = (new \ReflectionProperty(AbstractDriver::class, 'callbacks'))->getValue($driver);
        $checked = 0;
        foreach ($identifiers as $id) {
            $callback = $callbacks[$id] ?? null;
            if (!$callback instanceof StreamCallback) {
                continue;
            }
            ++$checked;
            $this->assertTrue(\is_resource($callback->stream), 'Registered stream watchers, including disabled ones, must not outlive their streams.');
        }
        $this->assertGreaterThan(0, $checked, 'Retained process pipes must exercise the watcher lifetime assertion.');
    }
}
