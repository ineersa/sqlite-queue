<?php

declare(strict_types=1);

namespace Ineersa\SqliteQueue\Sqlite;

/** Supported SQLite secure_delete policies for queue storage. */
enum SqliteSecureDeleteMode: string
{
    case Fast = 'fast';
    case On = 'on';
}
