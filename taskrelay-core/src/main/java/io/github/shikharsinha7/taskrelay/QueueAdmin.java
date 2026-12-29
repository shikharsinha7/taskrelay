package io.github.shikharsinha7.taskrelay;

import io.github.shikharsinha7.taskrelay.sql.QueueDatabase;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/** Creates queues, changes their settings, pauses and resumes them. One instance can be shared by all threads. */
public final class QueueAdmin {

    /**
     * For new queues. A name ends up in URLs and in comma-separated lists of queues, such as the setting of a worker, so there is
     * no room in it for a slash, a comma or a space.
     */
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0," + (JobSpec.MAX_NAME_LENGTH - 1) + "}");

    private static final QueueSettings PAUSED = new QueueSettings(null, null, true);
    private static final QueueSettings NOT_PAUSED = new QueueSettings(null, null, false);

    private final QueueDatabase database;

    public QueueAdmin(DataSource dataSource) {
        this(new QueueDatabase(dataSource));
    }

    /** For tests that need a database access of their own. */
    QueueAdmin(QueueDatabase database) {
        this.database = database;
    }

    /** Every queue, by name. */
    public List<JobQueue> list() throws SQLException {
        return look(null);
    }

    public Optional<JobQueue> find(String name) throws SQLException {
        Objects.requireNonNull(name, "name"); // to the statement, null means every queue
        return look(name).stream().findFirst();
    }

    private List<JobQueue> look(String name) throws SQLException {
        return database.inTransaction((sql, connection) -> {
            sql.withoutJit(connection);
            return sql.listQueues(connection, name);
        });
    }

    /**
     * Creates a queue, or changes one that is there. What the settings leave out stays as it is. Two calls at the same moment that
     * change different things both count.
     *
     * @return true if the queue is new
     * @throws IllegalArgumentException if a new queue can't have this name
     */
    public boolean put(String name, QueueSettings settings) throws SQLException {
        return database.inTransaction((sql, connection) -> {
            if (sql.changeQueue(connection, name, settings)) {
                return false;
            }
            if (!NAME.matcher(name).matches()) {
                throw new IllegalArgumentException("the name of a queue is made of letters, digits, dots, underscores and dashes, begins"
                        + " with a letter or a digit, and has " + JobSpec.MAX_NAME_LENGTH + " characters at most");
            }
            boolean created = sql.createQueue(connection, name); // false if somebody else has done it just now
            sql.changeQueue(connection, name, settings);
            return created;
        });
    }

    /**
     * Makes the workers leave a queue alone, for example while something that its jobs need is down.
     *
     * <p><b>What it guarantees:</b> a claim that begins after this has returned takes nothing from this queue. A claim that is
     * already on its way sees the queue as it was when it began, and may still take jobs. It's a single statement and
     * lasts milliseconds, but that means a few jobs may start just after this has returned.
     *
     * <p>Nothing else changes. Jobs that are running go on to their end, and if their worker dies they are taken back as always. Jobs can
     * be enqueued, cancelled and replayed, and a failed one goes back to the queue. They all wait. Time doesn't: delays and
     * backoffs run out during the pause, so when it is over, everything that has become ready can start at once.
     *
     * <p>Pausing a queue that is paused changes nothing.
     *
     * @throws QueueNotFoundException if there is no such queue
     */
    public void pause(String name) throws SQLException {
        change(name, PAUSED);
    }

    /**
     * Ends a pause. A worker that has been idle notices within about a second.
     *
     * @throws QueueNotFoundException if there is no such queue
     */
    public void resume(String name) throws SQLException {
        change(name, NOT_PAUSED);
    }

    private void change(String name, QueueSettings settings) throws SQLException {
        if (!database.run((sql, connection) -> sql.changeQueue(connection, name, settings))) {
            throw new QueueNotFoundException(name);
        }
    }
}
