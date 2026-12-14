package com.linkedin.metadata.entity;

import com.linkedin.common.urn.Urn;
import com.linkedin.entity.AspectType;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.metadata.Constants;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.annotation.Nonnull;

/**
 * Turns the results of a synchronous ingest into the aspects it committed, by entity. Shared by
 * every place that reports persisted aspects, so they all agree on what counts as written.
 */
public final class PersistedAspects {

  private PersistedAspects() {}

  /**
   * The aspects committed by the ingest, as stored (after mutators), by entity. A timeseries aspect
   * is not written to SQL, and an item the ingest returns without a result or a new value is not
   * reported as written. An item that left the stored aspect unchanged yields no result and is not
   * reported; a semantic no-op is reported with the value already stored.
   */
  @Nonnull
  public static Map<Urn, EntityResponse> fromIngestResults(
      @Nonnull Collection<IngestResult> results) {
    final Map<Urn, EnvelopedAspectMap> aspectsByUrn = new LinkedHashMap<>();
    for (IngestResult ingestResult : results) {
      if (!ingestResult.isSqlCommitted()
          || ingestResult.getResult() == null
          || ingestResult.getResult().getNewValue() == null
          || ingestResult.getUrn() == null) {
        continue;
      }
      final String aspectName = ingestResult.getRequest().getAspectName();
      aspectsByUrn
          .computeIfAbsent(ingestResult.getUrn(), urn -> new EnvelopedAspectMap())
          .put(aspectName, toEnvelopedAspect(aspectName, ingestResult.getResult()));
    }

    final Map<Urn, EntityResponse> written = new LinkedHashMap<>();
    aspectsByUrn.forEach(
        (urn, aspects) ->
            written.put(
                urn,
                new EntityResponse()
                    .setUrn(urn)
                    .setEntityName(urn.getEntityType())
                    .setAspects(aspects)));
    return written;
  }

  private static EnvelopedAspect toEnvelopedAspect(
      @Nonnull String aspectName, @Nonnull UpdateAspectResult written) {
    final EnvelopedAspect envelopedAspect = new EnvelopedAspect();
    envelopedAspect.setName(aspectName);
    envelopedAspect.setVersion(Constants.ASPECT_LATEST_VERSION);
    envelopedAspect.setType(AspectType.VERSIONED);
    envelopedAspect.setValue(new com.linkedin.entity.Aspect(written.getNewValue().data()));
    if (written.getAuditStamp() != null) {
      envelopedAspect.setCreated(written.getAuditStamp());
    }
    if (written.getNewSystemMetadata() != null) {
      envelopedAspect.setSystemMetadata(written.getNewSystemMetadata());
    }
    return envelopedAspect;
  }
}
