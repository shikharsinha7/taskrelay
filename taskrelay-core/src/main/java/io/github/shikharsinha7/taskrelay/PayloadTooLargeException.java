package io.github.shikharsinha7.taskrelay;

/** The payload is over {@link JobSpec#MAX_PAYLOAD_BYTES}. Store the data somewhere and enqueue a reference to it. */
public class PayloadTooLargeException extends IllegalArgumentException {

    public PayloadTooLargeException(int bytes) {
        super("payload is " + bytes + " bytes; the limit is " + JobSpec.MAX_PAYLOAD_BYTES);
    }
}
