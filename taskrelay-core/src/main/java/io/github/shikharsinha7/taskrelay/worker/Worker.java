package io.github.shikharsinha7.taskrelay.worker;

import io.github.shikharsinha7.taskrelay.JobHandler;
import io.github.shikharsinha7.taskrelay.TransactionalJobHandler;
import io.github.shikharsinha7.taskrelay.background.Loop;
import io.github.shikharsinha7.taskrelay.background.Reaper;
import io.github.shikharsinha7.taskrelay.metrics.Guarded;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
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
 * <p>and calls {@link #close()} before it ends, from a shutdown hook for example.
 *
 * <p>The data source should be a pool with at least {@code slots + 4} connections: one for each slot, the poller, the
 * heartbeater, the reaper, and the thread that writes into the table {@code workers} that this one is alive. It needs one more for each of those that a program starts beside its worker, a
 * {@link io.github.shikharsinha7.taskrelay.schedule.Scheduler} for cron schedules, and a
 * {@link io.github.shikharsinha7.taskrelay.background.Purge} that deletes old jobs. With fewer, handlers can hold all of them while a heartbeat waits, and healthy jobs lose their leases.
 */
public final class Worker implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Worker.class);

    /** It takes a millisecond, unless the database is gone. */
    private static final Duration TIME_TO_SAY_GOODBYE = Duration.ofSeconds(1);

    private final String id;
    private final Duration shutdownGrace;
    private final Duration timeToStop;
    private final SlotPool slots;
    private final Heartbeater heartbeater;
    private final JobRunner runner;
    private final Reaper reaper;
    private final Loop poller;
    private final Presence presence;

    private Worker(Builder builder) {
        QueueEvents events = Guarded.of(builder.events);
        this.id = builder.id;
        this.shutdownGrace = builder.shutdownGrace;
        this.timeToStop = builder.timeToStop;
        this.slots = new SlotPool(builder.slots);
        this.heartbeater = new Heartbeater(builder.database, System::nanoTime, events);
        this.runner = new JobRunner(builder.database, heartbeater, builder.plain, builder.transactional, builder.maxRuntimes, events);
        Poller polling = new Poller(new Claimer(builder.database, id, builder.queues, events), slots, runner::run);
        heartbeater.start();
        this.reaper = Reaper.start(builder.database, builder.reaperInterval, events);
        this.poller = Loop.start("poller", polling::poll);
        this.presence = new Presence(builder.database, id, builder.queues);
        log.info("worker {} started: queues {}, {} slots", id, builder.queues, builder.slots);
    }

    public static Builder on(DataSource dataSource) {
        return new Builder(new QueueDatabase(dataSource));
    }

    /** As in {@code jobs.worker_id}: host, process and a random part. */
    public String id() {
        return id;
    }

    /** How many jobs can run at the same time. */
    public int slots() {
        return slots.size();
    }

    /** How many jobs are running, stuck ones included. */
    public int busySlots() {
        return slots.busy();
    }

    /**
     * How many of the slots are lost: their handlers were interrupted at least five seconds ago, because of their limit or because the lease was
     * gone, and are still running. Java can't end a thread, so only the handler itself can give such a slot back. If this is as high as
     * {@link #slots()}, the worker looks healthy and does nothing, and only a new process helps.
     */
    public int stuckHandlers() {
        return heartbeater.stuckHandlers();
    }

    /**
     * Claims nothing more and gives the running handlers time to finish, 20 s if nothing else was set. Then it interrupts them.
     * A handler that stops has its job put back into the queue at once, and the attempt doesn't count. A transactional one that goes on for two
     * more seconds loses its connection, so that it doesn't wait for the database. One that ignores the
     * interrupt for five seconds is left behind: its work may still happen, so its job stays running until its lease ends.
     *
     * <p>Whoever stops the process has to allow for both, or the jobs wait for their leases as after a crash.
     */
    @Override
    public void close() {
        long start = System.nanoTime();
        log.info("worker {} is closing; its running jobs have {} s", id, shutdownGrace.toSeconds());
        Thread goodbye = Thread.startVirtualThread(presence::close); // nobody waits for it: only dashboards want to know
        poller.close();
        reaper.close();
        if (!slots.awaitIdle(shutdownGrace.minusNanos(System.nanoTime() - start))) {
            runner.stopHandlers();
            if (!slots.awaitIdle(timeToStop)) {
                log.warn("worker {}: not every handler stops when it's interrupted; those jobs wait for their leases to end", id);
            }
        }
        slots.close();
        heartbeater.close(); // last: the jobs that were still running needed it
        try {
            goodbye.join(TIME_TO_SAY_GOODBYE);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("worker {} stopped", id);
    }

    public static final class Builder {

        private static final Duration LONGEST_LIMIT = Duration.ofDays(365);

        private final QueueDatabase database;
        private final Map<String, JobHandler> plain = new HashMap<>();
        private final Map<String, TransactionalJobHandler> transactional = new HashMap<>();
        private final Map<String, Duration> maxRuntimes = new HashMap<>();
        private String id = newId();
        private List<String> queues = List.of("default");
        private int slots = 5;
        private Duration reaperInterval = Reaper.DEFAULT_INTERVAL;
        private QueueEvents events = QueueEvents.NONE;
        private Duration shutdownGrace = Duration.ofSeconds(20);
        private Duration timeToStop = RunningJob.STUCK_AFTER;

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

        /** Who hears of everything that a program could want to count. */
        public Builder events(QueueEvents events) {
            this.events = events;
            return this;
        }

        /** How long {@link Worker#close()} lets handlers go on before it interrupts them. */
        public Builder shutdownGrace(Duration grace) {
            this.shutdownGrace = grace;
            return this;
        }

        /** For tests: how long a handler has to react to the interrupt. */
        Builder timeToStop(Duration time) {
            this.timeToStop = time;
            return this;
        }

        /** A handler without a limit. If it hangs, its job is running and its slot is taken until somebody ends the process. */
        public Builder handler(String type, JobHandler handler) {
            checkIsNew(type);
            plain.put(type, handler);
            return this;
        }

        /**
         * A handler that may run for this long and is then interrupted, a tenth of a second later at most. If it ends with an exception, the job has
         * failed and is tried again like after any other failure. If it doesn't end, the job is tried again when its lease is over.
         */
        public Builder handler(String type, Duration maxRuntime, JobHandler handler) {
            limit(type, maxRuntime);
            return handler(type, handler);
        }

        /** @see #handler(String, JobHandler) */
        public Builder transactionalHandler(String type, TransactionalJobHandler handler) {
            checkIsNew(type);
            transactional.put(type, handler);
            return this;
        }

        /**
         * Like {@link #handler(String, Duration, JobHandler)}, and two seconds after the interrupt the connection is closed too. That ends a handler
         * that waits for an answer from PostgreSQL, which an interrupt doesn't.
         */
        public Builder transactionalHandler(String type, Duration maxRuntime, TransactionalJobHandler handler) {
            limit(type, maxRuntime);
            return transactionalHandler(type, handler);
        }

        private void limit(String type, Duration maxRuntime) {
            if (maxRuntime.compareTo(Duration.ofMillis(1)) < 0 || maxRuntime.compareTo(LONGEST_LIMIT) > 0) {
                throw new IllegalArgumentException("the limit for jobs of type " + type + " must be from 1 ms to " + LONGEST_LIMIT.toDays()
                        + " days, not " + maxRuntime);
            }
            checkIsNew(type);
            maxRuntimes.put(type, maxRuntime);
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
