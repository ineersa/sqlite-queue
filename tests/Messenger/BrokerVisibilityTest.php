<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Tests\Messenger;

use Amp\DeferredFuture;
use Amp\TimeoutCancellation;
use Ineersa\SqliteQueue\Client;
use Ineersa\SqliteQueue\Command\BrokerCommand;
use Ineersa\SqliteQueue\Protocol\Limits;
use Ineersa\SqliteQueue\Tests\Messenger\Fixtures\NativeApp\Message\NativeProbeMessage;
use Ineersa\SqliteQueue\Tests\Messenger\Fixtures\NativeApp\NativeKernel;
use Ineersa\SqliteQueue\Tests\Support\ClockFile;
use Ineersa\SqliteQueue\Tests\Support\IsolatedDatabase;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Bundle\FrameworkBundle\Console\Application;
use Symfony\Component\Clock\Clock;
use Symfony\Component\Clock\MockClock;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\BufferedOutput;
use Symfony\Component\Console\Tester\CommandTester;
use Symfony\Component\Filesystem\Filesystem;
use Symfony\Component\Messenger\Handler\HandlersLocator;
use Symfony\Component\Messenger\MessageBus;
use Symfony\Component\Messenger\Middleware\HandleMessageMiddleware;

use function Amp\async;

final class BrokerVisibilityTest extends TestCase
{
    private const int FIXED_CLOCK_MILLISECONDS = 1_700_000_000_000;
    private const int OVERFLOW_MARKER_REPETITIONS = 200;

    public static function configuredLeases(): iterable
    {
        yield 'bundle configuration' => [[], 15000, 15, 'full'];
        yield 'CLI synchronous override' => [['--synchronous' => 'normal'], 15000, 15, 'full'];
        yield 'CLI override' => [['--redeliver-timeout' => '20', '--synchronous' => 'full'], 20000, 15, 'normal'];
        yield 'default' => [[], 60000, null, 'normal'];
    }

    #[DataProvider('configuredLeases')]
    public function testNativeBrokerLeaseSurvivesSixSecondHandler(array $options, int $lease, ?int $configuredSeconds, string $configuredMode): void
    {
        $fixture = new IsolatedDatabase();
        $project = $fixture->directory().'/app';
        $filesystem = new Filesystem();
        $filesystem->mirror(__DIR__.'/Fixtures/NativeApp/config', $project.'/config');
        if (null !== $configuredSeconds) {
            $filesystem->dumpFile($project.'/config/packages/sqlite_queue.yaml', "sqlite_queue:\n    redeliver_timeout: $configuredSeconds\n    synchronous: $configuredMode\n");
        }
        $clock = new MockClock('2026-10-03 00:00:00 UTC');
        $previousClock = Clock::get();
        Clock::set($clock);
        $now = $clock->now()->getTimestamp() * 1000;
        ClockFile::configure($fixture->path(), $now);
        $kernel = new NativeKernel($project);
        $kernel->boot();
        $application = new Application($kernel);
        $application->setAutoExit(false);
        $application->setCatchExceptions(false);
        $this->assertSame(null === $configuredSeconds ? 'normal' : $configuredMode, $application->find('sqlite-queue:broker')->getDefinition()->getOption('synchronous')->getDefault());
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
        $run = async(static fn (): int => $application->run(new ArrayInput($options + [
            'command' => 'sqlite-queue:broker',
            '--database' => $fixture->path(),
            '--endpoint' => $fixture->directory().'/queue.sock',
        ]), $output));
        try {
            $ready->getFuture()->await(new TimeoutCancellation(15));
            $owner = Client::connect($fixture->directory().'/queue.sock');
            $competitor = Client::connect($fixture->directory().'/queue.sock');
            try {
                $owner->send('jobs', 'handler-effect');
                $delivery = $owner->receive('jobs');
                $this->assertNotNull($delivery);
                $this->assertSame($now, $delivery->availableAt);
                $this->assertSame($now + $lease, $delivery->reservedUntil);
                $handled = [];
                $bus = new MessageBus([new HandleMessageMiddleware(new HandlersLocator([
                    NativeProbeMessage::class => [function (NativeProbeMessage $message) use ($clock, $competitor, $fixture, &$handled): void {
                        // Simulate a handler taking longer than the original five-second lease.
                        $clock->modify('+6 seconds');
                        ClockFile::set($fixture->path(), $clock->now()->getTimestamp() * 1000);
                        $this->assertNull($competitor->receive('jobs'));
                        $handled[] = $message;
                    }],
                ]))]);
                $message = new NativeProbeMessage($delivery->body);
                $bus->dispatch($message);
                $this->assertSame([$message], $handled);
                $owner->acknowledge($delivery->receipt);
                $this->assertNull($competitor->receive('jobs'));
            } finally {
                $owner->close();
                $competitor->close();
            }
        } finally {
            if (!$run->isComplete()) {
                posix_kill(getmypid(), \SIGTERM);
            }
            $this->assertSame(0, $run->await(new TimeoutCancellation(15)));
            $kernel->shutdown();
            Clock::set($previousClock);
            $filesystem->remove($project);
            $fixture->remove();
        }
    }

    public static function invalidLeases(): iterable
    {
        foreach (['0', '-1', '1.5', 'invalid', (string) (intdiv(\PHP_INT_MAX, 1000) + 1)] as $value) {
            yield $value => [$value];
        }
    }

    public function testStandaloneDefaultKeepsPublishedPayloadAndConnectionLimits(): void
    {
        $command = new BrokerCommand();
        $this->assertSame((string) Limits::MAX_PAYLOAD, $command->getDefinition()->getOption('max-payload')->getDefault());
        $this->assertSame((string) Limits::MAX_CONNECTIONS, $command->getDefinition()->getOption('max-connections')->getDefault());
        $this->assertSame('fast', $command->getDefinition()->getOption('secure-delete')->getDefault());
    }

    public static function configuredSecureDeleteModes(): iterable
    {
        yield 'default fast' => [null, [], 'fast', 'fast'];
        yield 'YAML quoted on' => ["'on'", [], 'on', 'on'];
        yield 'CLI fast overrides YAML on' => ["'on'", ['--secure-delete' => 'fast'], 'on', 'fast'];
        yield 'CLI on overrides YAML fast' => ['fast', ['--secure-delete' => 'on'], 'fast', 'on'];
    }

    /**
     * @param array<string, string> $cliOptions
     */
    #[DataProvider('configuredSecureDeleteModes')]
    public function testBundleAndCliSecureDeletePrecedence(
        ?string $yamlValue,
        array $cliOptions,
        string $expectedDefault,
        string $expectedEffective,
    ): void {
        $fixture = new IsolatedDatabase();
        $project = $fixture->directory().'/app';
        $filesystem = new Filesystem();
        $filesystem->mirror(__DIR__.'/Fixtures/NativeApp/config', $project.'/config');
        if (null !== $yamlValue) {
            $filesystem->dumpFile($project.'/config/packages/sqlite_queue.yaml', "sqlite_queue:\n    secure_delete: $yamlValue\n");
        }
        $previousClock = getenv(ClockFile::ENVIRONMENT_VARIABLE);
        ClockFile::configure($fixture->path(), self::FIXED_CLOCK_MILLISECONDS);
        $kernel = new NativeKernel($project);
        $kernel->boot();
        $application = new Application($kernel);
        $application->setAutoExit(false);
        $application->setCatchExceptions(false);
        $command = $application->find('sqlite-queue:broker');
        $this->assertSame($expectedDefault, $command->getDefinition()->getOption('secure-delete')->getDefault());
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
        $run = async(static fn (): int => $application->run(new ArrayInput($cliOptions + [
            'command' => 'sqlite-queue:broker',
            '--database' => $fixture->path(),
            '--endpoint' => $fixture->directory().'/queue.sock',
        ]), $output));
        try {
            $ready->getFuture()->await(new TimeoutCancellation(15));
            $client = Client::connect($fixture->directory().'/queue.sock');
            $marker = 'SECURE-DELETE-OVERFLOW-MARKER-'.$expectedEffective.'-';
            $payload = str_repeat($marker, self::OVERFLOW_MARKER_REPETITIONS);
            try {
                $id = $client->send('jobs', $payload);
                $delivery = $client->receive('jobs');
                $this->assertNotNull($delivery);
                $this->assertSame($id, $delivery->id);
                $client->acknowledge($delivery->receipt);
            } finally {
                $client->close();
            }
        } finally {
            if (!$run->isComplete()) {
                posix_kill(getmypid(), \SIGTERM);
            }
            $exitCode = $run->await(new TimeoutCancellation(15));
            $kernel->shutdown();
            $filesystem->remove($project);
        }
        try {
            $this->assertSame(0, $exitCode);
            $bytes = file_get_contents($fixture->path());
            $this->assertIsString($bytes);
            if ('on' === $expectedEffective) {
                $this->assertStringNotContainsString($marker, $bytes);
            } else {
                $this->assertStringContainsString($marker, $bytes);
            }
        } finally {
            putenv(false === $previousClock ? ClockFile::ENVIRONMENT_VARIABLE : ClockFile::ENVIRONMENT_VARIABLE.'='.$previousClock);
            $fixture->remove();
        }
    }

    public static function invalidSecureDeleteModes(): iterable
    {
        foreach (['off', 'normal', 'full', '1', 'invalid'] as $mode) {
            yield $mode => [$mode];
        }
    }

    #[DataProvider('invalidSecureDeleteModes')]
    public function testInvalidCliSecureDeleteFailsBeforeStartup(string $value): void
    {
        $tester = new CommandTester(new BrokerCommand());
        $this->assertSame(1, $tester->execute(['--secure-delete' => $value]));
        $this->assertStringContainsString('InvalidArgumentException', $tester->getDisplay());
    }

    #[DataProvider('invalidSecureDeleteModes')]
    public function testBundleRejectsInvalidSecureDeleteMode(string $mode): void
    {
        $fixture = new IsolatedDatabase();
        $project = $fixture->directory().'/app';
        $filesystem = new Filesystem();
        $filesystem->mirror(__DIR__.'/Fixtures/NativeApp/config', $project.'/config');
        $filesystem->dumpFile($project.'/config/packages/sqlite_queue.yaml', "sqlite_queue:\n    secure_delete: $mode\n");
        $kernel = new NativeKernel($project);
        try {
            $this->expectException(\Symfony\Component\Config\Definition\Exception\InvalidConfigurationException::class);
            $this->expectExceptionMessage('sqlite_queue.secure_delete');
            $kernel->boot();
        } finally {
            $kernel->shutdown();
            $filesystem->remove($project);
            $fixture->remove();
        }
    }

    public function testBundleConfigurationHonorsRaisedPayloadAndConnectionLimits(): void
    {
        $fixture = new IsolatedDatabase();
        $project = $fixture->directory().'/app';
        $filesystem = new Filesystem();
        $filesystem->mirror(__DIR__.'/Fixtures/NativeApp/config', $project.'/config');
        $filesystem->dumpFile($project.'/config/packages/sqlite_queue.yaml', "sqlite_queue:\n    max_payload: 2000000\n    max_connections: 80\n");
        $kernel = new NativeKernel($project);
        try {
            $kernel->boot();
            $application = new Application($kernel);
            $command = $application->find('sqlite-queue:broker');
            $this->assertSame('2000000', $command->getDefinition()->getOption('max-payload')->getDefault());
            $this->assertSame('80', $command->getDefinition()->getOption('max-connections')->getDefault());
        } finally {
            $kernel->shutdown();
            $filesystem->remove($project);
            $fixture->remove();
        }
    }

    public function testStandaloneDefaultKeepsSixtySecondRedelivery(): void
    {
        $this->assertSame('60', (new BrokerCommand())->getDefinition()->getOption('redeliver-timeout')->getDefault());
    }

    public function testCommandAcceptsBothSecondBoundaries(): void
    {
        $this->assertSame('1', (new BrokerCommand(1))->getDefinition()->getOption('redeliver-timeout')->getDefault());
        $maximum = intdiv(\PHP_INT_MAX, 1000);
        $this->assertSame((string) $maximum, (new BrokerCommand($maximum))->getDefinition()->getOption('redeliver-timeout')->getDefault());
    }

    public static function invalidConfiguredSeconds(): iterable
    {
        yield 'zero' => [0, 'Redelivery timeout must be positive seconds.'];
        yield 'negative' => [-1, 'Redelivery timeout must be positive seconds.'];
        yield 'overflow' => [intdiv(\PHP_INT_MAX, 1000) + 1, 'Redelivery timeout exceeds the supported milliseconds range.'];
    }

    #[DataProvider('invalidConfiguredSeconds')]
    public function testInvalidConfiguredSecondsAreRejected(int $seconds, string $message): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage($message);
        new BrokerCommand($seconds);
    }

    #[DataProvider('invalidLeases')]
    public function testInvalidCliLeaseFailsBeforeStartup(string $value): void
    {
        $tester = new CommandTester(new BrokerCommand());
        $this->assertSame(1, $tester->execute(['--redeliver-timeout' => $value]));
        $this->assertStringContainsString('InvalidArgumentException', $tester->getDisplay());
    }

    public static function invalidSynchronousModes(): iterable
    {
        foreach (['off', 'extra', 'automatic', 'invalid'] as $mode) {
            yield [$mode];
        }
    }

    #[DataProvider('invalidSynchronousModes')]
    public function testBundleRejectsInvalidSynchronousMode(string $mode): void
    {
        $fixture = new IsolatedDatabase();
        $project = $fixture->directory().'/app';
        $filesystem = new Filesystem();
        $filesystem->mirror(__DIR__.'/Fixtures/NativeApp/config', $project.'/config');
        $filesystem->dumpFile($project.'/config/packages/sqlite_queue.yaml', "sqlite_queue:\n    synchronous: $mode\n");
        $kernel = new NativeKernel($project);
        try {
            $this->expectException(\Symfony\Component\Config\Definition\Exception\InvalidConfigurationException::class);
            $this->expectExceptionMessage('sqlite_queue.synchronous');
            $kernel->boot();
        } finally {
            $kernel->shutdown();
            $filesystem->remove($project);
            $fixture->remove();
        }
    }
}
