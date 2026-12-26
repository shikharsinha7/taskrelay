package io.github.shikharsinha7.taskrelay.schedule;

/** There is no such schedule. */
public final class ScheduleNotFoundException extends RuntimeException {

    public ScheduleNotFoundException(long id) {
        super("there is no schedule " + id);
    }
}
