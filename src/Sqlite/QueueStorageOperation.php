<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Sqlite;

enum QueueStorageOperation: string
{
    case Insert = 'insert';
    case Claim = 'claim';
    case Settle = 'settle';
    case Keepalive = 'keepalive';
    case Eligibility = 'eligibility';
    /** Shutdown-only serial barrier; not part of the client wire protocol. */
    case Drain = 'drain';
}
