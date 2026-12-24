package io.github.shikharsinha7.taskrelay.support;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.slf4j.LoggerFactory;

/**
 * While this is open, only errors are logged. For tests in which hundreds of workers are lost: the last words of each, with a
 * stack trace, are of no use to anybody. One can be open inside another.
 */
public final class Quiet implements AutoCloseable {

    private final Map<Logger, Level> before;

    public Quiet() {
        before = List.of("io.github.shikharsinha7.taskrelay", "com.zaxxer.hikari").stream()
                .map(name -> (Logger) LoggerFactory.getLogger(name))
                .collect(Collectors.toMap(logger -> logger, Logger::getEffectiveLevel));
        before.keySet().forEach(logger -> logger.setLevel(Level.ERROR));
    }

    @Override
    public void close() {
        before.forEach(Logger::setLevel);
    }
}
