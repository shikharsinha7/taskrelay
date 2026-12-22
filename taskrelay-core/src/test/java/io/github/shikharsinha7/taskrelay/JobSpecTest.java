package io.github.shikharsinha7.taskrelay;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import io.github.shikharsinha7.taskrelay.JobSpec.Builder;
import java.time.Duration;
import java.time.Instant;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/** The limits on a job, checked before anything reaches the database. */
class JobSpecTest {

    @Test
    void everythingButTheTypeHasADefault() {
        JobSpec spec = JobSpec.of("send_email").build();

        assertThat(spec).isEqualTo(new JobSpec("default", "send_email", "{}", 0, null, Duration.ZERO,
                null, null, null, null));
    }

    @Test
    void thePayloadLimitIsInBytesAndIncludesTheLastOne() {
        String exactly64K = "\"" + "x".repeat(JobSpec.MAX_PAYLOAD_BYTES - 2) + "\"";
        assertThatCode(() -> JobSpec.of("t").payload(exactly64K).build()).doesNotThrowAnyException();
        assertThatExceptionOfType(PayloadTooLargeException.class)
                .isThrownBy(() -> JobSpec.of("t").payload(exactly64K + " ").build())
                .withMessage("payload is 65537 bytes; the limit is 65536");

        // 30,000 characters, but three bytes each in UTF-8
        assertThatExceptionOfType(PayloadTooLargeException.class)
                .isThrownBy(() -> JobSpec.of("t").payload("\"" + "₹".repeat(30_000) + "\"").build());
    }

    @Test
    void valuesOutsideTheLimitsAreRefused() {
        refused(spec -> spec.priority(11), "priority must be from -10 to 10, not 11");
        refused(spec -> spec.priority(-11), "priority must be from -10 to 10, not -11");
        refused(spec -> spec.maxAttempts(0), "maxAttempts must be from 1 to 100, not 0");
        refused(spec -> spec.maxAttempts(101), "maxAttempts must be from 1 to 100, not 101");
        refused(spec -> spec.delay(Duration.ofSeconds(-1)), "delay must not be negative");
        refused(spec -> spec.delay(Duration.ofSeconds(1)).runAt(Instant.now()), "give runAt or a delay, not both");
        refused(spec -> spec.queue(" "), "queue must be 1 to 200 characters and not blank");
        refused(spec -> spec.dedupeKey(""), "dedupeKey must be 1 to 200 characters and not blank");
        refused(spec -> spec.enqueueKey("x".repeat(201)), "enqueueKey must be 1 to 200 characters and not blank");
        refused(spec -> spec.serializationKey(""), "serializationKey must be 1 to 200 characters and not blank");
        assertThatIllegalArgumentException().isThrownBy(() -> JobSpec.of("").build());
    }

    @Test
    void theValuesRightAtTheLimitsAreAccepted() {
        assertThatCode(() -> {
            JobSpec.of("x".repeat(200)).priority(10).maxAttempts(100).enqueueKey("k".repeat(200)).build();
            JobSpec.of("t").priority(-10).maxAttempts(1).delay(Duration.ZERO).runAt(Instant.EPOCH).build();
        }).doesNotThrowAnyException();
    }

    private static void refused(UnaryOperator<Builder> change, String message) {
        assertThatIllegalArgumentException().isThrownBy(() -> change.apply(JobSpec.of("t")).build())
                .withMessage(message);
    }
}
