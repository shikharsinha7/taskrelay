package io.github.shikharsinha7.taskrelay.worker;

import io.github.shikharsinha7.taskrelay.JobHandler;
import io.github.shikharsinha7.taskrelay.TransactionalJobHandler;
import io.github.shikharsinha7.taskrelay.background.Loop;
import io.github.shikharsinha7.taskrelay.background.Reaper;
import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Claims jobs and runs them, with a fixed number of threads. A program that embeds the queue starts one of these:
 *
 * <pre>{@code
 * Worker worker = Worker.on(dataSource)
 *         .transactionalHandler("send_receipt", (job, transaction) -> ...)
 *         .handler("resize_image", job -> ...)
 *         .start();
 * }</pre>
 *
 * <p>The data source should be a pool with at least {@code slots + 4} connections: one for each slot, the poller, the
 * heartbeater, the reaper and, later, the cron scheduler. With fewer, handlers can hold all of them while a heartbeat waits,
 * and healthy jobs lose their leases.
 */
public final class Worker implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Worker.class);

    private final String id;
    private final SlotPool slots;
    private final Heartbeater heartbeater;
    private final Reaper reaper;
    private final Loop poller;

    private Worker(Builder builder) {
        this.id = builder.id;
        this.slots = new SlotPool(builder.slots);
        this.heartbeater = new Heartbeater(builder.database, System::nanoTime);
        JobRunner runner = new JobRunner(builder.database, heartbeater, builder.plain, builder.transactional);
        Poller polling = new Poller(new Claimer(builder.database, id, builder.queues), slots, runner::run);
        heartbeater.start();
        this.reaper = Reaper.start(builder.database, builder.reaperInterval);
        this.poller = Loop.start("poller", polling::poll);
        log.info("worker {} started: queues {}, {} slots", id, builder.queues, builder.slots);
    }

    public static Builder on(DataSource dataSource) {
        return new Builder(new QueueDatabase(dataSource));
    }

    /** As in {@code jobs.worker_id}: host, process and a random part. */
    public String id() {
        return id;
    }

    /** Claims nothing more, and waits until the running jobs have ended. */
    @Override
    public void close() {
        poller.close();
        slots.close();
        heartbeater.close(); // not earlier: the jobs that were still running needed it
        reaper.close();
        log.info("worker {} stopped", id);
    }

    public static final class Builder {

        private final QueueDatabase database;
        private final Map<String, JobHandler> plain = new HashMap<>();
        private final Map<String, TransactionalJobHandler> transactional = new HashMap<>();
        private String id = newId();
        private List<String> queues = List.of("default");
        private int slots = 5;
        private Duration reaperInterval = Reaper.DEFAULT_INTERVAL;

        /** For tests that need a database access of their own. */
        Builder(QueueDatabase database) {
            this.database = database;
        }

        Builder id(String id) {
            this.id = id;
            return this;
        }

        public Builder queues(String... queues) {
            this.queues = List.of(queues);
            return this;
        }

        /** How many jobs run at the same time. */
        public Builder slots(int slots) {
            this.slots = slots;
            return this;
        }

        /** How often it looks for jobs, of any queue, whose worker went silent. */
        public Builder reapEvery(Duration interval) {
            this.reaperInterval = interval;
            return this;
        }

        public Builder handler(String type, JobHandler handler) {
            checkIsNew(type);
            plain.put(type, handler);
            return this;
        }

        public Builder transactionalHandler(String type, TransactionalJobHandler handler) {
            checkIsNew(type);
            transactional.put(type, handler);
            return this;
        }

        private void checkIsNew(String type) {
            if (plain.containsKey(type) || transactional.containsKey(type)) {
                throw new IllegalArgumentException("two handlers for jobs of type " + type);
            }
        }

        public Worker start() {
            if (queues.isEmpty() || slots < 1 || (plain.isEmpty() && transactional.isEmpty())) {
                throw new IllegalStateException("a worker needs a queue, a slot and a handler");
            }
            return new Worker(this);
        }

        private static String newId() {
            String host;
            try {
                host = InetAddress.getLocalHost().getHostName();
            } catch (UnknownHostException e) {
                host = "unknown-host";
            }
            return host + ":" + ProcessHandle.current().pid() + ":" + UUID.randomUUID().toString().substring(0, 8);
        }
    }
}
