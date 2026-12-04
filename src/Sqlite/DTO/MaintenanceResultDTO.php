<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Sqlite\DTO;

use Ineersa\SqliteQueue\Sqlite\MaintenanceOutcomeEnum;

final readonly class MaintenanceResultDTO
{
    /** Error is absent when SQLite did not raise an exception. */
    public function __construct(public MaintenanceOutcomeEnum $outcome, public ?string $error)
    {
    }
}
