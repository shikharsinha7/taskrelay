package io.github.shikharsinha7.taskrelay.app.demo;

import io.github.shikharsinha7.taskrelay.JobContext;
import io.github.shikharsinha7.taskrelay.TransactionalJobHandler;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import tools.jackson.databind.json.JsonMapper;

/**
 * Hangs at its first attempt and does its work at the next one, to show what a time limit does. The payload says how it hangs:
 *
 * <ul>
 * <li>{@code {}}: it waits for something that never comes. An interrupt ends that.
 * <li>{@code {"how": "sql"}}: it waits for PostgreSQL. An interrupt doesn't end that, but its connection is closed two seconds later.
 * <li>{@code {"how": "stubborn"}}: it ignores every interrupt. Nothing ends that but the end of its worker, which has one slot less until then.
 * </ul>
 */
public final class HangingHandler implements TransactionalJobHandler {

    public static final String TYPE = "effect_hangs";

    /** {@link DemoHandlers} registers it with this limit. The other demo handlers have none. */
    public static final Duration LIMIT = Duration.ofSeconds(5);

    private static final JsonMapper JSON = new JsonMapper();

    private final EffectHandler effect = new EffectHandler();

    @Override
    public void handle(JobContext job, Connection transaction) throws Exception {
        if (job.attempt() == 1) {
            hang(JSON.readTree(job.payload()).path("how").asString("sleep"), transaction);
        }
        effect.handle(job, transaction);
    }

    private static void hang(String how, Connection transaction) throws Exception {
        switch (how) {
            case "sql" -> {
                try (Statement statement = transaction.createStatement()) {
                    statement.execute("SELECT pg_sleep(86400)");
                }
            }
            case "stubborn" -> {
                while (true) {
                    try {
                        Thread.sleep(Duration.ofDays(1));
                    } catch (InterruptedException e) {
                        // what a careless handler does
                    }
                }
            }
            default -> Thread.sleep(Duration.ofDays(1));
        }
    }
}
