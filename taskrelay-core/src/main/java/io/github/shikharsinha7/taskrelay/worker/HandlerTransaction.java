package io.github.shikharsinha7.taskrelay.worker;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;

/**
 * The connection a transactional handler gets. It does everything except what would break the guarantee the handler was
 * written for, and what nobody would notice until it's too late:
 *
 * <ul>
 * <li>End the transaction. Work the handler committed by itself stays when the job's completion is rejected.
 * <li>Leave READ COMMITTED. In a stricter level the transaction can't change a row that others have changed since it began.
 *     The heartbeats change the job's row all the time, so a job that lasts longer than the first of them could never be
 *     completed (SQLSTATE 40001), on this attempt or on any other.
 * </ul>
 */
final class HandlerTransaction {

    private HandlerTransaction() {
    }

    static Connection of(Connection connection) {
        return (Connection) Proxy.newProxyInstance(HandlerTransaction.class.getClassLoader(),
                new Class<?>[] {Connection.class}, (proxy, method, arguments) -> {
                    boolean refused = switch (method.getName()) {
                        case "commit", "close", "abort", "setAutoCommit", "setTransactionIsolation" -> true;
                        case "rollback" -> arguments == null; // rolling back to a savepoint is fine
                        default -> false;
                    };
                    if (refused) {
                        throw new UnsupportedOperationException(method.getName()
                                + "() on a job's transaction: the worker began it in READ COMMITTED, and the worker ends it");
                    }
                    try {
                        return method.invoke(connection, arguments);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }
}
