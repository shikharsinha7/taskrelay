package io.github.shikharsinha7.taskrelay.app.metrics;

import java.util.Collection;
import java.util.HashSet;
import java.util.Set;

/**
 * Keeps a label from having more and more values. Each value is a time series of its own, which costs memory here and in Prometheus for as long
 * as both run. And names of queues and types of jobs come from whoever enqueues: a client with a bug could invent a new one for every job.
 */
final class Label {

    static final String OTHER = "other";

    private final Set<String> values; // guarded by this
    private final int most;

    private Label(Collection<String> values, int most) {
        this.values = new HashSet<>(values);
        this.most = most;
    }

    /** Only these. Everything else is "other". */
    static Label oneOf(Collection<String> values) {
        return new Label(values, values.size());
    }

    /** These, and whatever else comes, until there are so many of them. The rest is "other". */
    static Label atMost(int most, Collection<String> values) {
        return new Label(values, most);
    }

    synchronized String of(String value) {
        if (values.contains(value)) {
            return value;
        }
        if (values.size() < most) {
            values.add(value);
            return value;
        }
        return OTHER;
    }
}
