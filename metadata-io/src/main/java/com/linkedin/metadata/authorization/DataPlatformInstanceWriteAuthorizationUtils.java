package com.linkedin.metadata.authorization;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_INSTANCE_ASPECT_NAME;

import com.datahub.authorization.EntityFieldType;
import com.datahub.authorization.EntitySpec;
import com.datahub.authorization.FieldResolver;
import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.DataPlatformInstance;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.metadata.entity.ebean.batch.ProposedItem;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Lets the API authorization gate match {@code DATA_PLATFORM_INSTANCE} policies against the
 * instance a request proposes, when the entity has no instance stored yet. Mirrors the proposed
 * domains seeding in {@link DomainWriteAuthorizationUtils}.
 *
 * <p>Without this, the gate resolves the instance from the stored aspect only. An entity created by
 * another aspect first gets a default {@code dataPlatformInstance} without an instance, so an
 * instance-scoped writer is denied the write that sets the instance, which {@code
 * DataPlatformInstanceWriteAuthorizationValidator} would allow, and every write after it.
 *
 * <p>An entity that already has an instance is left alone: moving it to another instance is the
 * validator's decision, against both the current and the proposed instance.
 */
@Slf4j
public final class DataPlatformInstanceWriteAuthorizationUtils {

  private DataPlatformInstanceWriteAuthorizationUtils() {}

  /** Whether the gate should match against the proposed instance, given the stored aspect. */
  public static boolean shouldUseProposedInstanceForMatch(@Nullable DataPlatformInstance stored) {
    return stored == null || !stored.hasInstance();
  }

  /**
   * Seed proposed instances from batch items. Items for one URN are applied in order, so a PATCH is
   * resolved against an earlier item in the same request; the final value is seeded. A URN with an
   * item that cannot be resolved is not seeded.
   */
  public static void seedProposedInstancesForApiAuth(
      @Nonnull OperationContext opContext,
      @Nonnull AspectRetriever aspectRetriever,
      @Nonnull List<? extends BatchItem> batchItems) {
    List<BatchItem> instanceItems =
        batchItems.stream()
            .filter(item -> DATA_PLATFORM_INSTANCE_ASPECT_NAME.equals(item.getAspectName()))
            .collect(Collectors.toList());
    if (instanceItems.isEmpty()) {
      return;
    }
    Map<Urn, DataPlatformInstance> stored =
        loadStoredInstances(
            opContext,
            aspectRetriever,
            instanceItems.stream().map(BatchItem::getUrn).collect(Collectors.toSet()));

    Map<Urn, DataPlatformInstance> proposed = new HashMap<>();
    Set<Urn> unresolved = new HashSet<>();
    for (BatchItem item : instanceItems) {
      Urn urn = item.getUrn();
      DataPlatformInstance current =
          proposed.containsKey(urn) ? proposed.get(urn) : stored.get(urn);
      DataPlatformInstance after = resolveProposed(item, aspectRetriever, current);
      if (after == null) {
        unresolved.add(urn);
      } else {
        proposed.put(urn, after);
      }
    }
    unresolved.forEach(proposed::remove);
    seed(opContext, stored, proposed);
  }

  /** Seed proposed instances from raw MCPs (Rest.li and OpenAPI MCP ingest). */
  public static void seedProposedInstancesFromMcps(
      @Nonnull OperationContext opContext,
      @Nonnull EntityRegistry entityRegistry,
      @Nonnull AspectRetriever aspectRetriever,
      @Nonnull Collection<MetadataChangeProposal> mcps) {
    AuditStamp auditStamp =
        new AuditStamp().setActor(UrnUtils.getUrn("urn:li:corpuser:datahub")).setTime(0L);
    List<BatchItem> items = new ArrayList<>();
    for (MetadataChangeProposal mcp : mcps) {
      if (!DATA_PLATFORM_INSTANCE_ASPECT_NAME.equals(mcp.getAspectName())
          || mcp.getAspect() == null) {
        continue;
      }
      try {
        if (mcp.getEntityUrn() == null) {
          // An entity type this registry doesn't know can't be resolved; seed nothing for it.
          var entitySpec = entityRegistry.findEntitySpec(mcp.getEntityType());
          if (entitySpec.isEmpty()) {
            continue;
          }
          mcp =
              mcp.copy()
                  .setEntityUrn(
                      EntityKeyUtils.getUrnFromProposal(mcp, entitySpec.get().getKeyAspectSpec()));
        }
        items.add(ProposedItem.builder().build(mcp, auditStamp, entityRegistry));
      } catch (Exception e) {
        log.warn(
            "Failed to build batch item for dataPlatformInstance MCP (entityType={}): {}",
            mcp.getEntityType(),
            e.toString());
      }
    }
    seedProposedInstancesForApiAuth(opContext, aspectRetriever, items);
  }

  /** Seed already-resolved proposed instances, e.g. from snapshots. */
  public static void seedProposedInstances(
      @Nonnull OperationContext opContext,
      @Nonnull AspectRetriever aspectRetriever,
      @Nonnull Map<Urn, DataPlatformInstance> proposedByUrn) {
    if (proposedByUrn.isEmpty()) {
      return;
    }
    seed(
        opContext,
        loadStoredInstances(opContext, aspectRetriever, proposedByUrn.keySet()),
        proposedByUrn);
  }

  /** Stored {@code dataPlatformInstance} per URN, one read per entity type. */
  @Nonnull
  public static Map<Urn, DataPlatformInstance> loadStoredInstances(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull AspectRetriever aspectRetriever,
      @Nonnull Set<Urn> urns) {
    Map<Urn, DataPlatformInstance> result = new HashMap<>();
    // The aspect retriever scopes a lookup to the first URN's entity type.
    Map<String, Set<Urn>> byEntityType =
        urns.stream()
            .collect(
                Collectors.groupingBy(Urn::getEntityType, Collectors.toCollection(HashSet::new)));
    for (Set<Urn> typeUrns : byEntityType.values()) {
      Map<Urn, Map<String, Aspect>> latest =
          aspectRetriever.getLatestAspectObjects(
              operationContext, typeUrns, Set.of(DATA_PLATFORM_INSTANCE_ASPECT_NAME));
      for (Urn urn : typeUrns) {
        Aspect aspect = latest.getOrDefault(urn, Map.of()).get(DATA_PLATFORM_INSTANCE_ASPECT_NAME);
        if (aspect != null) {
          result.put(urn, RecordUtils.toRecordTemplate(DataPlatformInstance.class, aspect.data()));
        }
      }
    }
    return result;
  }

  private static void seed(
      @Nonnull OperationContext opContext,
      @Nonnull Map<Urn, DataPlatformInstance> stored,
      @Nonnull Map<Urn, DataPlatformInstance> proposed) {
    for (Map.Entry<Urn, DataPlatformInstance> entry : proposed.entrySet()) {
      Urn urn = entry.getKey();
      DataPlatformInstance after = entry.getValue();
      if (!after.hasInstance() || !shouldUseProposedInstanceForMatch(stored.get(urn))) {
        continue;
      }
      opContext
          .getAuthorizationContext()
          .putSessionResourceFieldOverride(
              new EntitySpec(urn.getEntityType(), urn.toString()),
              EntityFieldType.DATA_PLATFORM_INSTANCE,
              FieldResolver.getResolverFromValues(Set.of(after.getInstance().toString())));
    }
  }

  @Nullable
  private static DataPlatformInstance resolveProposed(
      @Nonnull BatchItem item,
      @Nonnull AspectRetriever aspectRetriever,
      @Nullable DataPlatformInstance current) {
    try {
      return PatchItemImpl.resolveProposedAspect(
          item, current, aspectRetriever, DataPlatformInstance.class);
    } catch (Exception e) {
      log.warn(
          "Failed to resolve proposed dataPlatformInstance for urn={}: {}",
          item.getUrn(),
          e.toString());
      return null;
    }
  }
}
