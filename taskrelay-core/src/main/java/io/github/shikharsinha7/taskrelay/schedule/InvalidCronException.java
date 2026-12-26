package io.github.shikharsinha7.taskrelay.schedule;

/** Not a cron expression, or one that is never due. The message says why. */
public final class InvalidCronException extends IllegalArgumentException {

    InvalidCronException(String message) {
        super(message);
    }
}
