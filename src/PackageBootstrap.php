<?php

declare(strict_types=1);

namespace Kinetis\QueueSql;

use Kinetis\Config\Config;
use Kinetis\Container\AppScope;
use Kinetis\Container\PackageBootstrapInterface;
use Kinetis\Container\RequestScope;
use Kinetis\DatabaseBridge\TransactionalListenerInvoker;

/**
 * Declared via extra.kinetis and run ahead of the application's own
 * bootstrap.php. Binds kinetis/database-bridge's TransactionalListenerInvoker
 * to {@see SqlTransactionalListenerInvoker} on every request scope, so
 * nothing of it lives in the application scope. An application that binds
 * the interface itself keeps its own binding: the scope binds this one only
 * when nothing is registered for it. Whether a queued listener is enlisted
 * is decided per call, from the queue the request resolves.
 */
final class PackageBootstrap implements PackageBootstrapInterface
{
    #[\Override]
    public function register(AppScope $app, Config $config): void
    {
        $app->onRequestScopeCreated(static function (RequestScope $scope): void {
            if ($scope->isRegistered(TransactionalListenerInvoker::class)) {
                return;
            }

            $scope->bind(TransactionalListenerInvoker::class, SqlTransactionalListenerInvoker::class);
        });
    }
}
