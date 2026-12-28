package io.github.shikharsinha7.taskrelay.chaos;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.support.Cable;
import io.github.shikharsinha7.taskrelay.support.Hooks;
import io.github.shikharsinha7.taskrelay.support.TestDatabase;
import io.github.shikharsinha7.taskrelay.worker.Worker;
import java.io.IOException;
import java.time.Duration;
import java.util.function.Consumer;
import javax.sql.DataSource;

/**
 * A real worker with one slot, on a machine of its own: everything it says to the database goes through one cable. That makes
 * two things possible which a process does to all of its threads at once. It can freeze, so that no heartbeat goes out either.
 * And it can die: its connections are closed under it, PostgreSQL rolls back what was open, and it never says another word.
 */
final class Machine {

    /** One each for the slot, the poller, the heartbeater, the reaper and the presence. */
    private static final int CONNECTIONS = 5;

    private final Cable cable;
    private final HikariDataSource pool;
    private Worker worker; // guarded by this
    private volatile boolean frozen;

    Machine(TestDatabase database) throws IOException {
        cable = Cable.to(database);
        HikariConfig config = new HikariConfig();
        config.setDataSource(Hooks.withoutAbortWhile(() -> frozen, cable.database().dataSource()));
        config.setMaximumPoolSize(CONNECTIONS);
        pool = new HikariDataSource(config);
    }

    /** @param handlers registers the handlers. They may call back into this machine at once */
    synchronized void start(Consumer<Worker.Builder> handlers) {
        Worker.Builder builder = Worker.on(pool).slots(1).reapEvery(Duration.ofMillis(200));
        handlers.accept(builder);
        worker = builder.start();
    }

    /** For handlers that do their work on a connection of their own. */
    DataSource database() {
        return pool;
    }

    void freeze() {
        frozen = true;
        cable.cut();
    }

    void thaw() {
        cable.mend();
        frozen = false;
    }

    /** As after a SIGKILL, when the kernel closes the sockets of the dead process. */
    void die() throws IOException {
        cable.close();
        pool.close(); // its threads are still there, and shouldn't wait half a minute for a connection that will never come
    }

    /** Waits until the last handler has ended, and then stops the threads. A dead machine has some too. */
    synchronized void close() throws IOException {
        worker.close();
        pool.close();
        cable.close();
    }
}
