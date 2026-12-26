package io.github.shikharsinha7.taskrelay.schedule;

/** Another schedule has this name. */
public final class ScheduleNameTakenException extends RuntimeException {

    ScheduleNameTakenException(String name) {
        super("there is a schedule called \"" + name + "\" already");
    }
}
