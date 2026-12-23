package io.github.shikharsinha7.taskrelay;

/** The worker lost the job while its handler was running. Let it through: whatever the handler still does is wasted. */
public class LeaseLostException extends RuntimeException {

    public LeaseLostException(String message) {
        super(message);
    }
}
