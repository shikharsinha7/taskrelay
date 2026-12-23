package io.github.shikharsinha7.taskrelay.support;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.util.concurrent.Callable;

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

    private static Connection wrap(Connection connection, Hook hook) {
        return (Connection) Proxy.newProxyInstance(Hooks.class.getClassLoader(), new Class<?>[] {Connection.class},
                (proxy, method, arguments) -> hook.around(method, arguments, () -> {
                    try {
                        return method.invoke(connection, arguments);
                    } catch (InvocationTargetException e) {
                        throw (Exception) e.getCause();
                    }
                }));
    }

    private interface Hook {
        Object around(Method method, Object[] arguments, Callable<Object> call) throws Exception;
    }
}
