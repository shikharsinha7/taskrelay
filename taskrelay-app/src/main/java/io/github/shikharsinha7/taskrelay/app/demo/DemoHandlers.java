package io.github.shikharsinha7.taskrelay.app.demo;

import io.github.shikharsinha7.taskrelay.JobHandler;
import io.github.shikharsinha7.taskrelay.TransactionalJobHandler;
import io.github.shikharsinha7.taskrelay.worker.Worker;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.sql.DataSource;

/**
 * Every handler this application has. The workers run them. The API only knows their names, and refuses a job that no worker
 * could run.
 */
public final class DemoHandlers {

    private final Map<String, TransactionalJobHandler> transactional;
    private final Map<String, JobHandler> plain;
    private final HangingHandler hanging = new HangingHandler();

    public DemoHandlers(DataSource dataSource) {
        transactional = Map.of(
                EffectHandler.TYPE, new EffectHandler(),
                SlowEffectHandler.TYPE, new SlowEffectHandler());
        plain = Map.of(
                PlainEffectHandler.TYPE, new PlainEffectHandler(dataSource),
                IdempotentEffectHandler.TYPE, new IdempotentEffectHandler(dataSource),
                PoisonHandler.TYPE, new PoisonHandler());
    }

    public Worker.Builder registerWith(Worker.Builder worker) {
        transactional.forEach(worker::transactionalHandler);
        plain.forEach(worker::handler);
        return worker.transactionalHandler(HangingHandler.TYPE, HangingHandler.LIMIT, hanging);
    }

    public Set<String> types() {
        Set<String> types = new TreeSet<>(transactional.keySet());
        types.addAll(plain.keySet());
        types.add(HangingHandler.TYPE);
        return types;
    }
}
