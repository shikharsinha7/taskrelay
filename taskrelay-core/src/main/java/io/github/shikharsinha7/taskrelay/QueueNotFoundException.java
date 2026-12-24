package io.github.shikharsinha7.taskrelay;

/** There is no queue with this name. Queues are created on purpose, so that a typo doesn't start one nobody works on. */
public class QueueNotFoundException extends RuntimeException {

    public QueueNotFoundException(String queue) {
        super("no queue called " + queue);
    }
}
