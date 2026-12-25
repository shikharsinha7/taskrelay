package io.github.shikharsinha7.taskrelay.sql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import org.junit.jupiter.api.Test;

/** Reading named statements out of a file and turning :name parameters into JDBC's question marks. No database. */
class SqlFileTest {

    @Test
    void eachNameLineStartsAStatementAndWhatComesBeforeTheFirstIsAHeader() {
        SqlFile file = SqlFile.parse("""
                -- a header
                -- name: first
                SELECT 1;

                -- name: second
                SELECT 2;
                """);

        assertThat(file.names()).containsExactly("first", "second");
        assertThat(file.get("first").jdbcSql()).isEqualTo("/* first */ SELECT 1;");
        assertThat(file.get("second").jdbcSql()).isEqualTo("/* second */ SELECT 2;");
    }

    @Test
    void parametersBecomeQuestionMarksInTheOrderTheyAppear() {
        SqlStatement statement = SqlStatement.parse("s", "UPDATE t SET a = :x, b = :y WHERE c = :x");

        assertThat(statement.jdbcSql()).isEqualTo("/* s */ UPDATE t SET a = ?, b = ? WHERE c = ?");
        assertThat(statement.parameters()).containsExactly("x", "y", "x");
    }

    @Test
    void castsStringsAndCommentsAreNotParameters() {
        SqlStatement statement = SqlStatement.parse("s", """
                -- don't read :this
                SELECT :payload::jsonb, 'at 10:30', 'it''s :not one' -- nor :that
                FROM t""");

        assertThat(statement.parameters()).containsExactly("payload");
        assertThat(statement.jdbcSql()).contains("?::jsonb, 'at 10:30', 'it''s :not one'")
                .doesNotContain("this").doesNotContain("that");
    }

    @Test
    void aNumberCanTakeThePlaceOfAParameterWhereverItStands() {
        SqlStatement statement = SqlStatement.parse("s", "SELECT 'why?', :a, :n FROM t WHERE b = :b LIMIT :n");

        SqlStatement five = statement.with("n", 5);

        assertThat(five.jdbcSql()).isEqualTo("/* s */ SELECT 'why?', ?, 5 FROM t WHERE b = ? LIMIT 5");
        assertThat(five.parameters()).containsExactly("a", "b");
        assertThat(statement.parameters()).as("the statement itself").containsExactly("a", "n", "b", "n");
    }

    @Test
    void twoStatementsWithOneNameAreRefused() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> SqlFile.parse("-- name: a\nSELECT 1;\n-- name: a\nSELECT 2;\n"))
                .withMessage("two statements are called a");
    }

    @Test
    void askingForAStatementOrAFileThatDoesNotExistSaysWhich() {
        assertThatIllegalArgumentException().isThrownBy(() -> SqlFile.parse("").get("nope"))
                .withMessage("no statement called nope");
        assertThatIllegalArgumentException().isThrownBy(() -> SqlFile.load("nope.sql"))
                .withMessage("no such SQL file: nope.sql");
    }

    @Test
    void aParameterThatIsMisspeltOrForgottenIsCaughtBeforeTheDatabaseSeesIt() {
        SqlStatement statement = SqlStatement.parse("s", "SELECT :right");

        assertThatIllegalArgumentException().isThrownBy(() -> statement.on(null).set("wrong", 1))
                .withMessage("s has no parameter :wrong");
        assertThatIllegalStateException().isThrownBy(() -> statement.on(null).update())
                .withMessage("s needs parameter :right");
    }
}
