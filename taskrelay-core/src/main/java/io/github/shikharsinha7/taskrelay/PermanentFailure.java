package io.github.shikharsinha7.taskrelay;

/**
 * Thrown by a handler that knows that trying again is pointless: the payload makes no sense, the customer doesn't exist. The
 * job is dead at once instead of after all its attempts, which at the defaults takes hours. Anything else that a handler
 * throws means "try again later".
 */
public class PermanentFailure extends RuntimeException {

    public PermanentFailure(String message) {
        super(message);
    }

    public PermanentFailure(String message, Throwable cause) {
        super(message, cause);
    }
}
