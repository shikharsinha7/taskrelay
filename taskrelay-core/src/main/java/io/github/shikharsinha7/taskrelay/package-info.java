/**
 * TaskRelay's core: a durable job queue on PostgreSQL, in plain JDBC.
 *
 * <p>There is no Spring here on purpose, so any Java program can embed the queue and enqueue jobs inside its own
 * transactions. The build checks this (maven-enforcer-plugin in {@code pom.xml}). The design is in
 * {@code docs/design.md}.
 */
package io.github.shikharsinha7.taskrelay;
