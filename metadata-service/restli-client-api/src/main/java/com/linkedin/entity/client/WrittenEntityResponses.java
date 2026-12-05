package com.linkedin.entity.client;

import com.linkedin.common.urn.Urn;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspectMap;
import java.util.Collection;
import java.util.Map;
import javax.annotation.Nonnull;

/** Combines the persisted aspects a client collects one ingest batch at a time. */
public final class WrittenEntityResponses {

  private WrittenEntityResponses() {}

  /**
   * Adds {@code batchResult} to {@code written}. When an entity is already present, its aspects are
   * merged and the later batch wins for an aspect that both report.
   */
  public static void merge(
      @Nonnull Map<Urn, EntityResponse> written, @Nonnull Collection<EntityResponse> batchResult) {
    for (EntityResponse response : batchResult) {
      final EntityResponse existing = written.get(response.getUrn());
      if (existing == null) {
        written.put(response.getUrn(), response);
      } else {
        final EnvelopedAspectMap merged = new EnvelopedAspectMap();
        merged.putAll(existing.getAspects());
        merged.putAll(response.getAspects());
        existing.setAspects(merged);
      }
    }
  }
}
