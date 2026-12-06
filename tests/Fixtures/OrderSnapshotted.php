<?php

declare(strict_types=1);

namespace Kinetis\QueueSql\Tests\Fixtures;

use stdClass;

/** An event JobSerializer refuses: a constructor value that is an object. */
final readonly class OrderSnapshotted
{
    public function __construct(public stdClass $snapshot) {}
}
