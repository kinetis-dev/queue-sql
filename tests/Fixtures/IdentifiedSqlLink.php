<?php

declare(strict_types=1);

namespace Kinetis\QueueSql\Tests\Fixtures;

use Kinetis\Persistence\Contract\ReportsDatabaseIdentity;
use Kinetis\Persistence\Contract\SqlLink;
use Kinetis\Persistence\Contract\SqlResult;
use Kinetis\Persistence\Contract\SqlTransaction;
use Kinetis\Persistence\Exception\TransactionException;
use RuntimeException;

/**
 * A link that reports $identity, or, given null, throws from
 * databaseIdentity() as an ORM SessionTransaction over an unidentified
 * transaction does. It runs no SQL.
 */
final class IdentifiedSqlLink implements SqlLink, ReportsDatabaseIdentity
{
    public function __construct(private readonly ?string $identity) {}

    #[\Override]
    public function databaseIdentity(): string
    {
        return $this->identity ?? throw new TransactionException('This link reports no database identity.');
    }

    #[\Override]
    public function query(string $sql): SqlResult
    {
        throw new RuntimeException('This link should never be queried.');
    }

    #[\Override]
    public function execute(string $sql, array $params = []): SqlResult
    {
        throw new RuntimeException('This link should never execute a statement.');
    }

    #[\Override]
    public function beginTransaction(): SqlTransaction
    {
        throw new RuntimeException('This link should never begin a transaction.');
    }

    #[\Override]
    public function close(): void
    {
    }

    #[\Override]
    public function isClosed(): bool
    {
        return false;
    }
}
