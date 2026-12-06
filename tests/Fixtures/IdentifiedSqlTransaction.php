<?php

declare(strict_types=1);

namespace Kinetis\QueueSql\Tests\Fixtures;

use Kinetis\Persistence\Contract\ReportsDatabaseIdentity;
use Kinetis\Persistence\Contract\SqlResult;
use Kinetis\Persistence\Contract\SqlTransaction;
use Kinetis\Persistence\Exception\TransactionException;

/**
 * A RecordingSqlTransaction that reports $identity, or, given null, throws
 * from databaseIdentity() as an ORM SessionTransaction over an
 * unidentified transaction does.
 */
final class IdentifiedSqlTransaction implements SqlTransaction, ReportsDatabaseIdentity
{
    public readonly RecordingSqlTransaction $recorded;

    public function __construct(private readonly ?string $identity)
    {
        $this->recorded = new RecordingSqlTransaction();
    }

    #[\Override]
    public function databaseIdentity(): string
    {
        return $this->identity ?? throw new TransactionException('This transaction reports no database identity.');
    }

    #[\Override]
    public function query(string $sql): SqlResult
    {
        return $this->recorded->query($sql);
    }

    #[\Override]
    public function execute(string $sql, array $params = []): SqlResult
    {
        return $this->recorded->execute($sql, $params);
    }

    #[\Override]
    public function beginTransaction(): SqlTransaction
    {
        return $this->recorded->beginTransaction();
    }

    #[\Override]
    public function commit(): void
    {
        $this->recorded->commit();
    }

    #[\Override]
    public function rollback(): void
    {
        $this->recorded->rollback();
    }

    #[\Override]
    public function afterCommit(callable $callback): void
    {
        $this->recorded->afterCommit($callback);
    }

    #[\Override]
    public function isActive(): bool
    {
        return $this->recorded->isActive();
    }

    #[\Override]
    public function close(): void
    {
        $this->recorded->close();
    }

    #[\Override]
    public function isClosed(): bool
    {
        return $this->recorded->isClosed();
    }
}
