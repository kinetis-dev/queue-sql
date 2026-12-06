<?php

declare(strict_types=1);

namespace Kinetis\QueueSql\Tests\Integration;

use Kinetis\Config\Config;
use Kinetis\Container\AppScope;
use Kinetis\DatabaseBridge\TransactionalEventDispatcher;
use Kinetis\Events\EventListenerRegistry;
use Kinetis\Events\ListenerInvokerInterface;
use Kinetis\Persistence\Contract\SqlLink;
use Kinetis\Persistence\Driver\MysqliAsyncClient;
use Kinetis\Persistence\Driver\PgsqlAsyncClient;
use Kinetis\Queue\InvokeListenerJob;
use Kinetis\Queue\QueuedListenerInvoker;
use Kinetis\Queue\QueueInterface;
use Kinetis\QueueSql\PackageBootstrap;
use Kinetis\QueueSql\SqlQueue;
use Kinetis\QueueSql\Tests\Fixtures\OrderPlaced;
use Kinetis\QueueSql\Tests\Fixtures\OrderPlacedListener;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * TransactionalEventDispatcher with this package's invoker against a real
 * server: a queued listener's job row commits and rolls back with the
 * dispatching transaction when the SqlQueue shares its database, and is
 * pushed after the commit when the queue's identity differs.
 *
 * Gated on MYSQL_HOST and POSTGRES_HOST, like kinetis/persistence's
 * real-backend tests.
 */
final class TransactionalDispatchTest extends TestCase
{
    /** @var list<SqlLink> */
    private array $links = [];

    protected function tearDown(): void
    {
        foreach ($this->links as $link) {
            $link->close();
        }

        $this->links = [];
    }

    /** @return iterable<string, array{'mysql'|'pgsql'}> */
    public static function dialects(): iterable
    {
        yield 'MySQL' => ['mysql'];
        yield 'PostgreSQL' => ['pgsql'];
    }

    #[DataProvider('dialects')]
    public function test_a_rolled_back_dispatch_leaves_no_job_row(string $dialect): void
    {
        $link = $this->connect($dialect);
        $dispatcher = $this->dispatcher(new SqlQueue($link));

        $transaction = $link->beginTransaction();
        $dispatcher->dispatch($transaction, new OrderPlaced(42));
        self::assertSame(1, self::jobs($transaction), 'the job row is written on the transaction');
        $transaction->rollback();

        self::assertSame(0, self::jobs($link));
    }

    #[DataProvider('dialects')]
    public function test_a_committed_dispatch_leaves_exactly_one_job_row(string $dialect): void
    {
        $link = $this->connect($dialect);
        $other = $this->connect($dialect, reset: false);
        $dispatcher = $this->dispatcher(new SqlQueue($link));

        $transaction = $link->beginTransaction();
        $dispatcher->dispatch($transaction, new OrderPlaced(42));
        self::assertSame(0, self::jobs($other), 'another connection sees nothing before COMMIT');
        $transaction->commit();

        self::assertSame(1, self::jobs($other));
        $row = $other->query('SELECT class, args FROM kinetis_queue_jobs')->fetchRow();
        self::assertSame(InvokeListenerJob::class, $row['class'] ?? null);
        self::assertSame(
            ['listenerClass' => OrderPlacedListener::class, 'method' => 'handle', 'eventClass' => OrderPlaced::class, 'eventArgs' => ['orderId' => 42]],
            json_decode((string) ($row['args'] ?? ''), true, flags: JSON_THROW_ON_ERROR),
        );
    }

    #[DataProvider('dialects')]
    public function test_a_queue_with_another_identity_is_pushed_after_the_commit(string $dialect): void
    {
        $link = $this->connect($dialect);
        [$host, $alias] = [self::host($dialect), gethostbyname(self::host($dialect))];

        if ($alias === $host) {
            self::markTestSkipped("{$host} resolves to itself, so no second spelling of the server is available.");
        }

        // The same server under its address: equal data, unequal identity,
        // which is all the invoker can compare.
        $queueLink = $this->connect($dialect, reset: false, host: $alias);
        self::assertNotSame($link->databaseIdentity(), $queueLink->databaseIdentity());
        $dispatcher = $this->dispatcher(new SqlQueue($queueLink));

        $transaction = $link->beginTransaction();
        $dispatcher->dispatch($transaction, new OrderPlaced(42));
        self::assertSame(0, self::jobs($transaction), 'nothing is written on the transaction');
        $transaction->commit();

        self::assertSame(1, self::jobs($link), 'the after-commit push wrote the job');

        $transaction = $link->beginTransaction();
        $dispatcher->dispatch($transaction, new OrderPlaced(43));
        $transaction->rollback();

        self::assertSame(1, self::jobs($link), 'a rolled-back dispatch pushes nothing');
    }

    private function dispatcher(SqlQueue $queue): TransactionalEventDispatcher
    {
        $registry = new EventListenerRegistry();
        $registry->register(OrderPlacedListener::class);

        $app = new AppScope();
        new PackageBootstrap()->register($app, new Config([]));
        $app->instance(EventListenerRegistry::class, $registry);
        $app->instance(QueueInterface::class, $queue);
        $app->instance(ListenerInvokerInterface::class, new QueuedListenerInvoker($queue));
        $app->boot();

        return $app->createRequestScope()->get(TransactionalEventDispatcher::class);
    }

    /** @param 'mysql'|'pgsql' $dialect */
    private function connect(string $dialect, bool $reset = true, ?string $host = null): MysqliAsyncClient|PgsqlAsyncClient
    {
        $host ??= self::host($dialect);
        $link = $dialect === 'mysql'
            ? new MysqliAsyncClient($host, getenv('MYSQL_USER') ?: 'testuser', getenv('MYSQL_PASSWORD') ?: 'testpass', getenv('MYSQL_DATABASE') ?: 'testdb', (int) (getenv('MYSQL_PORT') ?: 3306))
            : new PgsqlAsyncClient($host, getenv('POSTGRES_USER') ?: 'testuser', getenv('POSTGRES_PASSWORD') ?: 'testpass', getenv('POSTGRES_DATABASE') ?: 'testdb', (int) (getenv('POSTGRES_PORT') ?: 5432));
        $this->links[] = $link;

        if ($reset) {
            $link->query('DROP TABLE IF EXISTS kinetis_queue_jobs');
            $link->query($dialect === 'mysql' ? self::MYSQL_TABLE : self::PGSQL_TABLE);
        }

        return $link;
    }

    /** @param 'mysql'|'pgsql' $dialect */
    private static function host(string $dialect): string
    {
        $host = getenv($dialect === 'mysql' ? 'MYSQL_HOST' : 'POSTGRES_HOST');

        if ($host === false) {
            self::markTestSkipped(($dialect === 'mysql' ? 'MYSQL_HOST' : 'POSTGRES_HOST') . ' is not set — real-backend tests are environment-gated.');
        }

        return $host;
    }

    private static function jobs(SqlLink $link): int
    {
        return (int) ($link->query('SELECT COUNT(*) AS c FROM kinetis_queue_jobs')->fetchRow()['c'] ?? -1);
    }

    private const string MYSQL_TABLE = <<<'SQL'
        CREATE TABLE kinetis_queue_jobs (
            id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
            class VARCHAR(255) NOT NULL,
            queue VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'default',
            args TEXT NOT NULL,
            available_at DATETIME NOT NULL,
            reserved_at DATETIME NULL,
            reserved_token VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NULL,
            attempts INT UNSIGNED NOT NULL DEFAULT 0,
            max_attempts INT UNSIGNED NULL,
            metadata TEXT NULL,
            created_at DATETIME NOT NULL
        )
        SQL;

    private const string PGSQL_TABLE = <<<'SQL'
        CREATE TABLE kinetis_queue_jobs (
            id BIGSERIAL PRIMARY KEY,
            class VARCHAR(255) NOT NULL,
            queue VARCHAR(255) NOT NULL DEFAULT 'default',
            args TEXT NOT NULL,
            available_at TIMESTAMP NOT NULL,
            reserved_at TIMESTAMP NULL,
            reserved_token VARCHAR(32) NULL,
            attempts INT NOT NULL DEFAULT 0,
            max_attempts INT NULL,
            metadata TEXT NULL,
            created_at TIMESTAMP NOT NULL
        )
        SQL;
}
