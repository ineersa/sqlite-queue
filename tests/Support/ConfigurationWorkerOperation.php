<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Tests\Support;

use Fabpot\Amp\Sqlite\Worker\DTO\OperationResultDTO;
use Fabpot\Amp\Sqlite\Worker\Operation;
use Fabpot\Amp\Sqlite\Worker\Outcome;
use Fabpot\Amp\Sqlite\Worker\SqlExecutor;

/** Readback stays inside the executor's connection ownership. */
final readonly class ConfigurationWorkerOperation implements Operation
{
    public function __construct(private SqlExecutor $sql)
    {
    }

    public static function create(SqlExecutor $sql): self
    {
        return new self($sql);
    }

    public function run(array $parameters): OperationResultDTO
    {
        $pragma = $parameters['pragma'] ?? 'synchronous';
        $sql = match ($pragma) {
            'synchronous' => 'SELECT synchronous AS value FROM pragma_synchronous',
            'page_size' => 'SELECT page_size AS value FROM pragma_page_size',
            'secure_delete' => 'SELECT secure_delete AS value FROM pragma_secure_delete',
            default => throw new \InvalidArgumentException('Unsupported pragma readback.'),
        };
        $result = $this->sql->execute($sql, []);

        return new OperationResultDTO(Outcome::ReadOnly, ['value' => $result['rows'][0]['value']]);
    }
}
