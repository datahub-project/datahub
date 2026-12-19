package io.datahubproject.openapi.platforminstance;

/**
 * Makes another address of a claimed server resolve to that server's claim.
 *
 * @param platform the DataHub platform name, e.g. postgres
 * @param namespace the alias address as the platform's normalizer writes it
 * @param aliasOf the {@code dataPlatformConnection} URN of the claim it resolves to
 */
public record AliasRequest(String platform, String namespace, String aliasOf) {}
