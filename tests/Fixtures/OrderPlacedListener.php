<?php

declare(strict_types=1);

namespace Kinetis\QueueSql\Tests\Fixtures;

use Kinetis\Events\Listener;
use Kinetis\Events\ShouldQueue;

/** A queued listener; the real-backend tests only count its job rows. */
final readonly class OrderPlacedListener implements ShouldQueue
{
    #[Listener]
    public function handle(OrderPlaced $event): void
    {
    }
}
