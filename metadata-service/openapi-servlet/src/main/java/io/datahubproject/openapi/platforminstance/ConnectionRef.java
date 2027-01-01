package io.datahubproject.openapi.platforminstance;

/**
 * One connection's claim, by its {@code dataPlatformConnection} URN.
 *
 * @param connection the connection URN
 */
public record ConnectionRef(String connection) {}
