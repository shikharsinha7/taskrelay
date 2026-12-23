package io.github.shikharsinha7.taskrelay.app.demo;

import io.github.shikharsinha7.taskrelay.JobContext;
import io.github.shikharsinha7.taskrelay.TransactionalJobHandler;
import java.sql.Connection;

/**
 * {@link EffectHandler} with five seconds of work before it, which leaves time to kill the worker in the middle of a job. The
 * slow part comes before the SQL, so no transaction is open while it lasts.
 */
public final class SlowEffectHandler implements TransactionalJobHandler {

    public static final String TYPE = "effect_slow";

    private final EffectHandler effect = new EffectHandler();

    @Override
    public void handle(JobContext job, Connection transaction) throws Exception {
        Thread.sleep(5000);
        effect.handle(job, transaction);
    }
}
