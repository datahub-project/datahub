package io.datahubproject.openapi.platforminstance;

import java.util.List;

/**
 * Which claims to take a pipeline off.
 *
 * @param connections {@code dataPlatformConnection} URNs; null or absent means every claim that
 *     lists the pipeline
 */
public record PipelineRelease(List<String> connections) {}
