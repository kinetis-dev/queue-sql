<?php

declare(strict_types=1);

namespace Kinetis\QueueSql\Tests\Fixtures;

/** An event JobSerializer admits: scalar constructor data only. */
final readonly class OrderPlaced
{
    public function __construct(public int $orderId) {}
}
