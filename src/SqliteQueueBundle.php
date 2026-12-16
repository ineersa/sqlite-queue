<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue;

use Fabpot\Amp\Sqlite\SqliteConnector;
use Ineersa\SqliteQueue\Command\BrokerCommand;
use Ineersa\SqliteQueue\DependencyInjection\RegisterNativeConsumeWaitSubscriberPass;
use Ineersa\SqliteQueue\Messenger\TransportFactory;
use Ineersa\SqliteQueue\Protocol\Limits;
use Ineersa\SqliteQueue\Sqlite\SqliteSecureDeleteMode;
use Ineersa\SqliteQueue\Sqlite\SqliteSynchronousMode;
use Symfony\Component\Config\Definition\Configurator\DefinitionConfigurator;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Loader\Configurator\ContainerConfigurator;
use Symfony\Component\HttpKernel\Bundle\AbstractBundle;

use function Symfony\Component\DependencyInjection\Loader\Configurator\service;

/**
 * Registers the Messenger transport factory, native consume WAIT subscriber, and broker command.
 *
 * Standalone broker and client APIs do not boot this bundle. Symfony apps that enable Messenger
 * get factory autoconfiguration through the tagged TransportFactory and prompt idle WAIT for a
 * single sqlite-queue receiver consumed by the stock messenger:consume command.
 */
final class SqliteQueueBundle extends AbstractBundle
{
    public function getPath(): string
    {
        return \dirname(__DIR__);
    }

    public function build(ContainerBuilder $container): void
    {
        $container->addCompilerPass(new RegisterNativeConsumeWaitSubscriberPass());
    }

    public function configure(DefinitionConfigurator $definition): void
    {
        $definition->rootNode()->children()
            ->enumNode('synchronous')->values(['normal', 'full'])->defaultValue('normal')->end()
            ->enumNode('secure_delete')->values(['fast', 'on'])->defaultValue('fast')->end()
            ->integerNode('redeliver_timeout')->min(1)->max(intdiv(\PHP_INT_MAX, 1000))->defaultValue(BrokerCommand::DEFAULT_REDELIVER_TIMEOUT_SECONDS)->end()
            ->integerNode('max_payload')->min(1)->max(4_294_967_295 - 4 - 8192 - 380)->defaultValue(Limits::MAX_PAYLOAD)->end()
            ->integerNode('max_connections')->min(1)->defaultValue(Limits::MAX_CONNECTIONS)->end()
        ->end();
    }

    /** @param array<array-key, mixed> $config */
    public function loadExtension(array $config, ContainerConfigurator $container, ContainerBuilder $builder): void
    {
        $services = $container->services();

        $services->set(TransportFactory::class)
            ->autoconfigure(false)
            ->tag('messenger.transport_factory');

        // Default driver connector. Hosts replace this service to supply a configured ContextFactory.
        $services->set(SqliteConnector::class)
            ->autoconfigure(false);

        $services->set(BrokerCommand::class)
            ->arg('$redeliverTimeoutSeconds', $config['redeliver_timeout'])
            ->arg('$synchronous', SqliteSynchronousMode::from($config['synchronous']))
            ->arg('$maxPayload', $config['max_payload'])
            ->arg('$maxConnections', $config['max_connections'])
            ->arg('$connector', service(SqliteConnector::class))
            ->arg('$secureDelete', SqliteSecureDeleteMode::from($config['secure_delete']))
            ->autoconfigure(false)
            ->tag('console.command', ['command' => 'sqlite-queue:broker']);
    }
}
