<?php

declare(strict_types=1);

use function Castor\import;

// Global Castor generates its own ignored stubs for PHPStan; keep update notices off task output.
putenv('CASTOR_DISABLE_VERSION_CHECK=1');

if (!defined('CASTOR_USE_CHDIR')) {
    define('CASTOR_USE_CHDIR', true);
}

import(__DIR__.'/.castor/reports.php');
import(__DIR__.'/.castor/tasks.php');
