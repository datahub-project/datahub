package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.DATA_JOB_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_JOB_INPUT_OUTPUT_ASPECT_NAME;
import static com.linkedin.metadata.Constants.UPSTREAM_LINEAGE_ASPECT_NAME;

import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.models.EntitySpec;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import javax.annotation.Nonnull;

/**
 * Removes the urns of a retired entity type from the {@code query} of lineage: an upstream's {@code
 * query} and a fine-grained lineage's {@code query}, in {@code upstreamLineage} and in a data job's
 * {@code dataJobInputOutput}. The field is optional, so the cleanup unsets it and keeps the
 * lineage.
 *
 * <p>Every stored {@code upstreamLineage} of every entity type that has the aspect, and every
 * stored {@code dataJobInputOutput}, is scanned for the type's urns. The graph can't narrow it: an
 * upstream's {@code query} is the {@code via} of its {@code DownstreamOf} edge only in the search
 * index, a fine-grained lineage's edges start at its downstream fields rather than at the entity
 * that holds it, and some fine-grained lineages make no edge at all.
 */
public class LineageQueryPlace extends StoredAspectPlace {

  static final String ID = "lineageQueries";

  /** For each aspect, the paths that hold a query urn, and the field each is named as. */
  static final Map<String, Map<String, String>> QUERY_FIELDS = queryFields();

  public LineageQueryPlace(@Nonnull final AspectDao aspectDao) {
    super(aspectDao, QUERY_FIELDS);
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Override
  public void forEachCandidatePage(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Consumer<List<AspectRef>> consumer) {
    for (EntitySpec spec : run.getOpContext().getEntityRegistry().getEntitySpecs().values()) {
      if (spec.hasAspect(UPSTREAM_LINEAGE_ASPECT_NAME)) {
        run.renewLock();
        StoredAspectScan.forEachPage(
            run,
            aspectDao,
            spec.getName(),
            UPSTREAM_LINEAGE_ASPECT_NAME,
            RetiredPaging.PAGE_SIZE,
            consumer);
      }
    }
    run.renewLock();
    StoredAspectScan.forEachPage(
        run,
        aspectDao,
        DATA_JOB_ENTITY_NAME,
        DATA_JOB_INPUT_OUTPUT_ASPECT_NAME,
        RetiredPaging.PAGE_SIZE,
        consumer);
  }

  @Nonnull
  private static Map<String, Map<String, String>> queryFields() {
    final Map<String, String> upstreamLineage = new LinkedHashMap<>();
    upstreamLineage.put("/upstreams/*/query", "upstreamLineage.upstreams.query");
    upstreamLineage.put(
        "/fineGrainedLineages/*/query", "upstreamLineage.fineGrainedLineages.query");
    return Map.of(
        UPSTREAM_LINEAGE_ASPECT_NAME,
        Collections.unmodifiableMap(upstreamLineage),
        DATA_JOB_INPUT_OUTPUT_ASPECT_NAME,
        Map.of("/fineGrainedLineages/*/query", "dataJobInputOutput.fineGrainedLineages.query"));
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(
        CoveredField.field("upstreamLineage", "/upstreams/*/query"),
        CoveredField.field("upstreamLineage", "/fineGrainedLineages/*/query"),
        CoveredField.field("dataJobInputOutput", "/fineGrainedLineages/*/query"));
  }
}
