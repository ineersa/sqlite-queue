<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Sqlite;

enum MaintenanceOutcomeEnum: string
{
    case NotAttempted = 'not_attempted';
    case Completed = 'completed';
    case SkippedBelowThreshold = 'skipped_below_threshold';
    case Busy = 'busy';
    case Failed = 'failed';
    case DeadlineReached = 'deadline_reached';
}
