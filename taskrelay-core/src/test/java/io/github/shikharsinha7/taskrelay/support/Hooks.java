package io.github.shikharsinha7.taskrelay.support;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import javax.sql.DataSource;
import org.postgresql.ds.PGSimpleDataSource;

/** Makes something happen at an exact point in the code under test, instead of hoping the timing works out. */
public final class Hooks {

    private Hooks() {
    }

    /**
     * The same connection, except that the action runs just before each time the named statement is sent. Statements
     * carry their name in a comment, so the hook can recognise them.
     */
    public static Connection before(String statement, Connection connection, Callable<?> action) {
        return wrap(connection, (method, arguments, call) -> {
            if (method.getName().equals("prepareStatement")
                    && ((String) arguments[0]).startsWith("/* " + statement + " */")) {
                action.call();
            }
            return call.call();
        });
    }

    /** New connections to this database, all of them with such a hook. */
    public static DataSource before(String statement, TestDatabase database, Callable<?> action) {
        return new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                return before(statement, database.connect(), action);
            }
        };
    }

    /**
     * The same connection, except that the action runs just before the database hears from it for the n-th time, counted from 1. Every statement
     * counts, and so does the commit.
     */
    public static Connection beforeCall(int number, Connection connection, Callable<?> action) {
        AtomicInteger calls = new AtomicInteger();
        return wrap(connection, (method, arguments, call) -> {
            if ((method.getName().equals("prepareStatement") || method.getName().equals("commit")) && calls.incrementAndGet() == number) {
                action.call();
            }
            return call.call();
        });
    }

    /** The same connection, except that the action runs just before each call of this method, "rollback" for example. */
    public static Connection beforeMethod(String name, Connection connection, Callable<?> action) {
        return wrap(connection, (method, arguments, call) -> {
            if (method.getName().equals(name)) {
                action.call();
            }
            return call.call();
        });
    }

    /** The same connection, except that the action runs after each commit has gone through. If it throws, commit() does. */
    public static Connection afterCommit(Connection connection, Callable<?> action) {
        return wrap(connection, (method, arguments, call) -> {
            Object result = call.call();
            if (method.getName().equals("commit")) {
                action.call();
            }
            return result;
        });
    }

    /**
     * The same connections, except that abort() does nothing as long as this is true. A worker closes the connection of a handler that goes on after its lease
     * is lost, but not if its process is frozen, and these tests freeze only the handler and the network.
     */
    public static DataSource withoutAbortWhile(BooleanSupplier frozen, DataSource connections) {
        return new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                return wrap(connections.getConnection(), (method, arguments, call) ->
                        method.getName().equals("abort") && frozen.getAsBoolean() ? null : call.call());
            }
        };
    }

    /** The same connection, except that closing it does nothing. For code that opens one for a moment, again and again. */
    public static Connection withoutClose(Connection connection) {
        return wrap(connection, (method, arguments, call) -> method.getName().equals("close") ? null : call.call());
    }

    /** The same connections, except that somebody counts how often the named statement fails with this SQLSTATE. */
    public static DataSource countingFailures(String statement, String sqlState, DataSource connections, AtomicInteger count) {
        return new PGSimpleDataSource() {
            @Override
            public Connection getConnection() throws SQLException {
                return wrap(connections.getConnection(), (method, arguments, call) -> {
                    Object result = call.call();
                    return result instanceof PreparedStatement prepared && ((String) arguments[0]).startsWith("/* " + statement + " */")
                            ? countingFailures(prepared, sqlState, count) : result;
                });
            }
        };
    }

    private static PreparedStatement countingFailures(PreparedStatement statement, String sqlState, AtomicInteger count) {
        return wrap(PreparedStatement.class, statement, (method, arguments, call) -> {
            try {
                return call.call();
            } catch (SQLException e) {
                if (sqlState.equals(e.getSQLState())) {
                    count.incrementAndGet();
                }
                throw e;
            }
        });
    }

    private static Connection wrap(Connection connection, Hook hook) {
        return wrap(Connection.class, connection, hook);
    }

    private static <T> T wrap(Class<T> type, T real, Hook hook) {
        return type.cast(Proxy.newProxyInstance(Hooks.class.getClassLoader(), new Class<?>[] {type},
                (proxy, method, arguments) -> hook.around(method, arguments, () -> {
                    try {
                        return method.invoke(real, arguments);
                    } catch (InvocationTargetException e) {
                        throw (Exception) e.getCause();
                    }
                })));
    }

    private interface Hook {
        Object around(Method method, Object[] arguments, Callable<Object> call) throws Exception;
    }
}
