package io.github.shikharsinha7.taskrelay.app;

import java.time.ZoneOffset;
import java.util.TimeZone;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class TaskRelayApplication {

    public static void main(String[] args) {
        // The service runs in UTC whatever the host says. The JDBC driver sends the JVM's zone to PostgreSQL when it
        // connects, and the postgres:16 image rejects legacy zone names such as Asia/Calcutta.
        TimeZone.setDefault(TimeZone.getTimeZone(ZoneOffset.UTC));
        SpringApplication.run(TaskRelayApplication.class, args);
    }
}
