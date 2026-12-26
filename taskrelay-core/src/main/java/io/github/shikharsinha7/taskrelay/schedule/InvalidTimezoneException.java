package io.github.shikharsinha7.taskrelay.schedule;

/** Not the name of a time zone. */
public final class InvalidTimezoneException extends IllegalArgumentException {

    InvalidTimezoneException(String timezone) {
        super("there is no time zone \"" + timezone + "\". It has to be a name such as UTC, Asia/Kolkata or Europe/Berlin");
    }
}
