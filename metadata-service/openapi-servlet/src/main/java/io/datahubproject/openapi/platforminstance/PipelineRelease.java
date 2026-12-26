package io.datahubproject.openapi.platforminstance;

import java.util.List;

/**
 * Which pipeline to take off which claims.
 *
 * @param pipeline the recipe's pipeline_name; in the body, since a name may hold any character
 * @param connections {@code dataPlatformConnection} URNs; null or absent means every claim that
 *     lists the pipeline
 * @param dryRun report what would be released without writing anything
 */
public record PipelineRelease(String pipeline, List<String> connections, Boolean dryRun) {}
