<?php

declare(strict_types=1);

namespace Kinetis\QueueSql\Tests;

use Kinetis\Persistence\Driver\PdoPgsqlClient;
use Kinetis\QueueSql\SqlQueue;
use Kinetis\QueueSql\Tests\Fixtures\IdentifiedSqlLink;
use Kinetis\QueueSql\Tests\Fixtures\RecordingSqlLink;
use PHPUnit\Framework\TestCase;

/** SqlQueue::databaseIdentity() is its link's, or null when the link reports none. */
final class SqlQueueDatabaseIdentityTest extends TestCase
{
    public function test_a_driver_link_names_its_database(): void
    {
        $queue = new SqlQueue(new PdoPgsqlClient('pg.internal', 'queue_user', 'queue-secret', 'jobs'));

        self::assertSame('postgresql://pg.internal:5432/jobs', $queue->databaseIdentity());
    }

    public function test_an_identified_link_is_forwarded(): void
    {
        self::assertSame('mysql://db:3306/shop', new SqlQueue(new IdentifiedSqlLink('mysql://db:3306/shop'))->databaseIdentity());
    }

    public function test_a_link_without_an_identity_is_unknown(): void
    {
        self::assertNull(new SqlQueue(new RecordingSqlLink())->databaseIdentity());
    }

    public function test_a_link_that_refuses_to_name_its_database_is_unknown(): void
    {
        self::assertNull(new SqlQueue(new IdentifiedSqlLink(null))->databaseIdentity());
    }
}
