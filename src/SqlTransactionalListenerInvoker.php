<?php

declare(strict_types=1);

namespace Kinetis\QueueSql;

use Kinetis\Container\RequestScope;
use Kinetis\DatabaseBridge\TransactionalListenerInvoker;
use Kinetis\Persistence\Contract\ReportsDatabaseIdentity;
use Kinetis\Persistence\Contract\SqlTransaction;
use Kinetis\Persistence\Exception\TransactionException;
use Kinetis\Queue\InvokeListenerJob;
use Kinetis\Queue\JobSerializer;
use Kinetis\Queue\QueueInterface;

/**
 * Enlists a queued listener as an InvokeListenerJob row written with
 * {@see SqlQueue::pushOn()}, when the application's QueueInterface is a
 * SqlQueue on the transaction's own database. Decided on every call: the
 * queue is resolved only once a listener needs it, and a request whose
 * queue is another backend, or sits on another database, declines.
 *
 * Identities are compared exactly and an unknown one on either side
 * declines, so a row is never written to a database the queue does not
 * pop. The identity names no user: the transaction's user needs INSERT on
 * `kinetis_queue_jobs`, or the enlisted write fails the transaction.
 *
 * The event is serialized here, at dispatch time, as
 * Kinetis\Queue\QueuedListenerInvoker serializes it, so it holds only
 * values JobSerializer admits; an UnserializableJobException propagates.
 */
final readonly class SqlTransactionalListenerInvoker implements TransactionalListenerInvoker
{
    public function __construct(private RequestScope $scope) {}

    #[\Override]
    public function enlist(SqlTransaction $transaction, string $listenerClass, string $method, object $event): bool
    {
        $queue = $this->queueOn($transaction);

        if ($queue === null) {
            return false;
        }

        $serialized = JobSerializer::serialize($event);
        $queue->pushOn($transaction, new InvokeListenerJob($listenerClass, $method, $serialized['class'], $serialized['args']));

        return true;
    }

    /** The request's queue when it is a SqlQueue on the transaction's own database, or null. */
    private function queueOn(SqlTransaction $transaction): ?SqlQueue
    {
        if (!$this->scope->isRegistered(QueueInterface::class)) {
            return null;
        }

        $queue = $this->scope->get(QueueInterface::class);

        if (!$queue instanceof SqlQueue) {
            return null;
        }

        $identity = $queue->databaseIdentity();

        return $identity !== null && $identity === self::identityOf($transaction) ? $queue : null;
    }

    /** An ORM SessionTransaction throws when the transaction it wraps names no database. */
    private static function identityOf(SqlTransaction $transaction): ?string
    {
        if (!$transaction instanceof ReportsDatabaseIdentity) {
            return null;
        }

        try {
            return $transaction->databaseIdentity();
        } catch (TransactionException) {
            return null;
        }
    }
}
