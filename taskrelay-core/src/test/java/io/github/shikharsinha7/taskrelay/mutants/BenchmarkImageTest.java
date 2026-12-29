package io.github.shikharsinha7.taskrelay.mutants;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * The benchmark compares the product with a claim that waits for locked rows. That image is built outside of Maven, so nothing else would notice if it
 * was built from something that isn't that mistake any more.
 */
class BenchmarkImageTest {

    private static final Path STATEMENTS = Path.of("src/main/resources/io/github/shikharsinha7/taskrelay/sql/statements.sql");
    private static final Pattern SED = Pattern.compile("sed -i '/\\^(-- name: \\w+)\\$/,/\\^(-- name: \\w+)\\$/ s/([^/]+)/([^/]+)/'");

    @Test
    void theImageOfTheWaitingClaimIsMutantM11() throws IOException {
        Matcher sed = SED.matcher(Files.readString(Path.of("../scripts/bench/Dockerfile.for-update")));
        assertThat(sed.find()).as("the one command that changes the statements").isTrue();
        String original = Files.readString(STATEMENTS);
        int from = original.indexOf(sed.group(1) + "\n");
        int to = original.indexOf(sed.group(2) + "\n", from);

        String changed = original.substring(0, from) + original.substring(from, to).replace(sed.group(3), sed.group(4)) + original.substring(to);

        assertThat(changed).isNotEqualTo(original).isEqualTo(Mutant.M11.sql());
    }
}
