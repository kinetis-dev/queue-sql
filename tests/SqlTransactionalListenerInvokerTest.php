<?php

declare(strict_types=1);

namespace Kinetis\QueueSql\Tests;

use Kinetis\Config\Config;
use Kinetis\Container\AppScope;
use Kinetis\Container\RequestScope;
use Kinetis\DatabaseBridge\TransactionalListenerInvoker;
use Kinetis\Persistence\Contract\SqlTransaction;
use Kinetis\Queue\Exception\UnserializableJobException;
use Kinetis\Queue\InvokeListenerJob;
use Kinetis\Queue\QueueInterface;
use Kinetis\Queue\SyncQueue;
use Kinetis\QueueSql\PackageBootstrap;
use Kinetis\QueueSql\SqlQueue;
use Kinetis\QueueSql\SqlTransactionalListenerInvoker;
use Kinetis\QueueSql\Tests\Fixtures\IdentifiedSqlLink;
use Kinetis\QueueSql\Tests\Fixtures\IdentifiedSqlTransaction;
use Kinetis\QueueSql\Tests\Fixtures\OrderPlaced;
use Kinetis\QueueSql\Tests\Fixtures\OrderSnapshotted;
use Kinetis\QueueSql\Tests\Fixtures\RecordingSqlLink;
use Kinetis\QueueSql\Tests\Fixtures\RecordingSqlTransaction;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use stdClass;

/**
 * The queue-sql TransactionalListenerInvoker: it enlists a queued listener
 * on the transaction only when the bound queue is a SqlQueue on the
 * transaction's own database, and the bootstrap binds it per request scope
 * without replacing an application's binding.
 */
final class SqlTransactionalListenerInvokerTest extends TestCase
{
    private const string SHOP = 'mysql://db:3306/shop';

    public function test_a_sql_queue_on_the_transactions_database_writes_the_listener_job_on_the_transaction(): void
    {
        $transaction = new IdentifiedSqlTransaction(self::SHOP);

        $enlisted = self::invoker(new SqlQueue(new IdentifiedSqlLink(self::SHOP)))
            ->enlist($transaction, 'App\\Listeners\\SendReceipt', 'handle', new OrderPlaced(42));

        self::assertTrue($enlisted);
        self::assertCount(1, $transaction->recorded->executed);
        [$sql, $params] = $transaction->recorded->executed[0];
        self::assertStringStartsWith('INSERT INTO kinetis_queue_jobs', $sql);
        self::assertSame(InvokeListenerJob::class, $params[0]);
        self::assertSame(
            ['listenerClass' => 'App\\Listeners\\SendReceipt', 'method' => 'handle', 'eventClass' => OrderPlaced::class, 'eventArgs' => ['orderId' => 42]],
            json_decode($params[1], true, flags: JSON_THROW_ON_ERROR),
        );
        self::assertSame(0, $transaction->recorded->commits, 'the transaction stays its owner\'s to end');
    }

    /**
     * @return iterable<string, array{?QueueInterface, SqlTransaction}>
     */
    public static function declined(): iterable
    {
        yield 'no queue bound' => [null, new IdentifiedSqlTransaction(self::SHOP)];
        yield 'a queue that is not a SqlQueue' => [new SyncQueue(new AppScope()), new IdentifiedSqlTransaction(self::SHOP)];
        yield 'a SqlQueue on another database' => [new SqlQueue(new IdentifiedSqlLink('mysql://db:3306/reports')), new IdentifiedSqlTransaction(self::SHOP)];
        yield 'a SqlQueue whose link names no database' => [new SqlQueue(new RecordingSqlLink()), new IdentifiedSqlTransaction(self::SHOP)];
        yield 'a transaction that names no database' => [new SqlQueue(new IdentifiedSqlLink(self::SHOP)), new RecordingSqlTransaction()];
        yield 'a session transaction that refuses to name its database' => [new SqlQueue(new IdentifiedSqlLink(self::SHOP)), new IdentifiedSqlTransaction(null)];
    }

    #[DataProvider('declined')]
    public function test_it_declines_and_writes_nothing_without_a_sql_queue_on_the_same_database(?QueueInterface $queue, SqlTransaction $transaction): void
    {
        self::assertFalse(self::invoker($queue)->enlist($transaction, 'App\\Listeners\\SendReceipt', 'handle', new OrderPlaced(42)));

        $recorded = $transaction instanceof IdentifiedSqlTransaction ? $transaction->recorded : $transaction;
        self::assertInstanceOf(RecordingSqlTransaction::class, $recorded);
        self::assertSame([], $recorded->executed);
    }

    public function test_an_event_job_serializer_refuses_fails_before_anything_is_written(): void
    {
        $transaction = new IdentifiedSqlTransaction(self::SHOP);

        try {
            self::invoker(new SqlQueue(new IdentifiedSqlLink(self::SHOP)))
                ->enlist($transaction, 'App\\Listeners\\SendReceipt', 'handle', new OrderSnapshotted(new stdClass()));
            self::fail('Expected UnserializableJobException.');
        } catch (UnserializableJobException) {
        }

        self::assertSame([], $transaction->recorded->executed);
    }

    public function test_the_bootstrap_binds_the_invoker_per_request_scope(): void
    {
        $app = new AppScope();
        new PackageBootstrap()->register($app, new Config([]));
        $app->boot();

        $first = $app->createRequestScope();
        $second = $app->createRequestScope();

        self::assertInstanceOf(SqlTransactionalListenerInvoker::class, $first->get(TransactionalListenerInvoker::class));
        self::assertNotSame($first->get(TransactionalListenerInvoker::class), $second->get(TransactionalListenerInvoker::class));
        self::assertFalse($app->has(TransactionalListenerInvoker::class), 'nothing is bound in the application scope');
    }

    public function test_an_application_binding_is_kept(): void
    {
        $own = new class implements TransactionalListenerInvoker {
            public function enlist(SqlTransaction $transaction, string $listenerClass, string $method, object $event): bool
            {
                return false;
            }
        };
        $app = new AppScope();
        new PackageBootstrap()->register($app, new Config([]));
        $app->instance(TransactionalListenerInvoker::class, $own);
        $app->boot();

        self::assertSame($own, $app->createRequestScope()->get(TransactionalListenerInvoker::class));
    }

    private static function invoker(?QueueInterface $queue): SqlTransactionalListenerInvoker
    {
        $app = new AppScope();

        if ($queue !== null) {
            $app->instance(QueueInterface::class, $queue);
        }

        $app->boot();

        return new SqlTransactionalListenerInvoker($app->createRequestScope());
    }
}
