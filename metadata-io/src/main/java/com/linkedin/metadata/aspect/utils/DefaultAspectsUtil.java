package com.linkedin.metadata.aspect.utils;

import static com.linkedin.metadata.Constants.BROWSE_PATHS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.BROWSE_PATHS_V2_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATA_PLATFORM_INSTANCE_ASPECT_NAME;
import static com.linkedin.metadata.search.utils.BrowsePathUtils.buildDataPlatformUrn;
import static com.linkedin.metadata.search.utils.BrowsePathUtils.getDefaultBrowsePath;
import static com.linkedin.metadata.search.utils.BrowsePathV2Utils.getDefaultBrowsePathV2;

import com.linkedin.common.BrowsePaths;
import com.linkedin.common.BrowsePathsV2;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.SetMode;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringMap;
import com.linkedin.dataplatform.DataPlatformInfo;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.validation.CreateIfNotExistsValidator;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.DataPlatformInstanceUtils;
import com.linkedin.metadata.utils.EntityApiUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/** Consolidates logic for default aspects */
@Slf4j
public class DefaultAspectsUtil {
  private DefaultAspectsUtil() {}

  public static final Set<ChangeType> SUPPORTED_TYPES =
      Set.of(ChangeType.UPSERT, ChangeType.CREATE, ChangeType.CREATE_ENTITY, ChangeType.PATCH);

  private static boolean keyAspectExcludeFilter(BatchItem item) {
    return !item.getEntitySpec().getKeyAspectName().equals(item.getAspectName());
  }

  public static AspectsBatch withAdditionalChanges(
      @Nonnull OperationContext opContext,
      @Nonnull final AspectsBatch inputBatch,
      @Nonnull EntityService<?> entityService,
      boolean enableBrowseV2) {
    final Set<Urn> urnsWithExistingKeyAspects =
        entityService.exists(
            opContext,
            inputBatch.getMCPItems().stream()
                .filter(
                    item ->
                        SUPPORTED_TYPES.contains(item.getChangeType())
                            || requiresExistingEntity(item))
                .map(BatchItem::getUrn)
                .collect(Collectors.toSet()),
            true,
            true);
    final Predicate<BatchItem> kept =
        item ->
            !(item instanceof MCPItem mcpItem
                && requiresExistingEntity(mcpItem)
                && !urnsWithExistingKeyAspects.contains(mcpItem.getUrn()));
    if (log.isDebugEnabled()) {
      inputBatch.getMCPItems().stream()
          .filter(kept.negate())
          .forEach(
              item ->
                  log.debug(
                      "Dropping {} write to {}: entity does not exist and {} is set",
                      item.getAspectName(),
                      item.getUrn(),
                      Constants.IF_ENTITY_EXISTS_HEADER_NAME));
    }

    /*
     * 1. When deadlock occurs within the transaction the default entity key may need to be removed. This cannot happen
     *    if the batch is fixed with a key aspect prior to the transaction.
     * 2. The CreateIfNotExists validator makes decisions based on the presence of the key aspect which
     *    is based on a database read. We cannot allow manual key aspects to trick the validator into
     *    thinking the entity doesn't exist. This optimization avoids having to perform yet another read.
     * 3. Technically key aspects should always be a CREATE_ENTITY if not exist operation preserving accurate entity creation timestamps
     * Removing provided key aspect from input batch, will be replaced with default key aspect if needed based on
     * whether it exists in the database.
     */
    List<BatchItem> result =
        inputBatch.getItems().stream()
            .filter(DefaultAspectsUtil::keyAspectExcludeFilter)
            .filter(kept)
            .collect(Collectors.toCollection(LinkedList::new));
    // Key aspect restored if needed
    List<MCPItem> additionalChanges =
        DefaultAspectsUtil.getAdditionalChanges(
            opContext,
            inputBatch.getMCPItems().stream().filter(kept).toList(),
            urnsWithExistingKeyAspects,
            entityService,
            enableBrowseV2);

    // `result` was already validated upstream as part of original inputBatch;
    // Only additionalChanges needs validation here
    ValidationExceptionCollection exceptions =
        AspectsBatch.validateProposed(
            opContext, additionalChanges, inputBatch.getRetrieverContext(), opContext);

    if (!exceptions.isEmpty()) {
      throw new ValidationException(exceptions);
    }

    result.addAll(additionalChanges);
    return AspectsBatchImpl.builder()
        .retrieverContext(inputBatch.getRetrieverContext())
        .items(result)
        .buildWithoutValidation();
  }

  /**
   * Timeseries writes create their entity before the rest of the batch is applied, so guarded
   * writes to the same entity are checked here, against the entity as it was before the batch.
   */
  public static AspectsBatch withoutGuardedWritesToEntitiesCreatedByTimeseries(
      @Nonnull OperationContext opContext,
      @Nonnull AspectsBatch batch,
      @Nonnull EntityService<?> entityService) {
    final Set<Urn> timeseriesUrns =
        batch.getMCPItems().stream()
            .filter(DefaultAspectsUtil::isTimeseries)
            .map(BatchItem::getUrn)
            .collect(Collectors.toSet());
    final Set<Urn> guardedUrns =
        batch.getMCPItems().stream()
            .filter(item -> !isTimeseries(item) && requiresExistingEntity(item))
            .map(BatchItem::getUrn)
            .filter(timeseriesUrns::contains)
            .collect(Collectors.toSet());
    if (guardedUrns.isEmpty()) {
      return batch;
    }
    // forUpdate routes the read to the primary, so replica lag can't drop a write.
    final Set<Urn> existingUrns = entityService.exists(opContext, guardedUrns, true, true);
    return AspectsBatchImpl.builder()
        .retrieverContext(batch.getRetrieverContext())
        .items(
            batch.getItems().stream()
                .filter(
                    item ->
                        !(item instanceof MCPItem mcpItem
                            && !isTimeseries(mcpItem)
                            && requiresExistingEntity(mcpItem)
                            && guardedUrns.contains(mcpItem.getUrn())
                            && !existingUrns.contains(mcpItem.getUrn())))
                .toList())
        .failsOnRejection(batch.failsOnRejection())
        .buildWithoutValidation();
  }

  private static boolean isTimeseries(@Nonnull MCPItem item) {
    return item.getAspectSpec() != null && item.getAspectSpec().isTimeseries();
  }

  private static boolean requiresExistingEntity(@Nonnull MCPItem item) {
    return item.getHeader(Constants.IF_ENTITY_EXISTS_HEADER_NAME)
        .map(Boolean::parseBoolean)
        .orElse(false);
  }

  public static List<MCPItem> getAdditionalChanges(
      @Nonnull OperationContext opContext,
      @Nonnull Collection<MCPItem> batch,
      @Nonnull EntityService<?> entityService,
      boolean browsePathV2) {
    final Set<Urn> urns =
        batch.stream()
            .filter(item -> SUPPORTED_TYPES.contains(item.getChangeType()))
            .map(BatchItem::getUrn)
            .collect(Collectors.toSet());
    return getAdditionalChanges(
        opContext,
        batch,
        entityService.exists(opContext, urns, true, true),
        entityService,
        browsePathV2);
  }

  private static List<MCPItem> getAdditionalChanges(
      @Nonnull OperationContext opContext,
      @Nonnull Collection<MCPItem> batch,
      @Nonnull Set<Urn> urnsWithExistingKeyAspects,
      @Nonnull EntityService<?> entityService,
      boolean browsePathV2) {

    Map<Urn, List<MCPItem>> itemsByUrn =
        batch.stream()
            .filter(item -> SUPPORTED_TYPES.contains(item.getChangeType()))
            .filter(item -> !item.requiresExistingAspect())
            .collect(Collectors.groupingBy(BatchItem::getUrn));

    // create default aspects when key aspect is missing
    return itemsByUrn.entrySet().stream()
        .filter(aspectsEntry -> !urnsWithExistingKeyAspects.contains(aspectsEntry.getKey()))
        .flatMap(
            aspectsEntry -> {
              // Exclude aspects already in the batch
              Set<String> currentBatchAspectNames =
                  aspectsEntry.getValue().stream()
                      .map(BatchItem::getAspectName)
                      .collect(Collectors.toSet());

              // Generate key aspect and defaults
              List<Pair<String, RecordTemplate>> defaultAspects =
                  generateDefaultAspects(
                      opContext,
                      entityService,
                      aspectsEntry.getKey(),
                      currentBatchAspectNames,
                      browsePathV2);

              // First is the key aspect
              RecordTemplate entityKeyAspect = defaultAspects.get(0).getSecond();

              // pick the first item as a template (use entity information)
              MCPItem templateItem = aspectsEntry.getValue().get(0);

              // generate default aspects (including key aspect)
              return defaultAspects.stream()
                  .map(
                      entry ->
                          ChangeItemImpl.builder()
                              .build(
                                  getProposalFromAspectForDefault(
                                      entry.getKey(),
                                      entry.getValue(),
                                      entityKeyAspect,
                                      templateItem),
                                  templateItem.getAuditStamp(),
                                  opContext.getAspectRetriever()))
                  .filter(Objects::nonNull);
            })
        .collect(Collectors.toList());
  }

  /**
   * Generate default aspects
   *
   * @param entityService entity service
   * @param urn entity urn
   * @return a list of aspect name/aspect pairs to be written
   */
  private static List<Pair<String, RecordTemplate>> generateDefaultAspects(
      @Nonnull OperationContext opContext,
      @Nonnull EntityService<?> entityService,
      @Nonnull final Urn urn,
      @Nonnull Set<String> currentBatchAspectNames,
      boolean browsePathV2) {

    final List<Pair<String, RecordTemplate>> defaultAspects = new LinkedList<>();

    // Key Aspect
    final String keyAspectName = opContext.getKeyAspectName(urn);
    defaultAspects.add(
        Pair.of(keyAspectName, EntityApiUtils.buildKeyAspect(opContext.getEntityRegistry(), urn)));

    // Other Aspects
    defaultAspects.addAll(
        generateDefaultAspectsIfMissing(
            opContext,
            entityService,
            urn,
            defaultAspects.get(0).getSecond(),
            currentBatchAspectNames,
            browsePathV2));

    return defaultAspects;
  }

  /**
   * Generate default aspects if the aspect is NOT in the database.
   *
   * <p>Does not automatically create key aspects.
   *
   * @see #generateDefaultAspectsIfMissing if key aspects need autogeneration
   * @param entityService
   * @param urn entity urn
   * @param entityKeyAspect entity's key aspect
   * @return additional aspects to be written
   */
  private static List<Pair<String, RecordTemplate>> generateDefaultAspectsIfMissing(
      @Nonnull OperationContext opContext,
      @Nonnull EntityService<?> entityService,
      @Nonnull final Urn urn,
      RecordTemplate entityKeyAspect,
      @Nonnull Set<String> currentAspectNames,
      boolean browsePathV2) {
    EntityRegistry entityRegistry = opContext.getEntityRegistry();

    Set<String> fetchAspects =
        Stream.of(
                BROWSE_PATHS_ASPECT_NAME,
                BROWSE_PATHS_V2_ASPECT_NAME,
                DATA_PLATFORM_INSTANCE_ASPECT_NAME)
            // If browsePathV2 then exclude v1
            .filter(aspectName -> !(BROWSE_PATHS_ASPECT_NAME.equals(aspectName) && browsePathV2))
            // Exclude currently ingesting aspects
            .filter(aspectName -> !currentAspectNames.contains(aspectName))
            // Exclude in case when we have limited test entity registry which doesn't include these
            .filter(
                aspectName ->
                    entityRegistry
                        .getEntitySpec(urn.getEntityType())
                        .getAspectSpecMap()
                        .containsKey(aspectName))
            .collect(Collectors.toSet());

    if (!fetchAspects.isEmpty()) {

      Set<String> latestAspects =
          entityService.getLatestAspectsForUrn(opContext, urn, fetchAspects, true).keySet();

      return fetchAspects.stream()
          .filter(aspectName -> !latestAspects.contains(aspectName))
          .map(
              aspectName -> {
                switch (aspectName) {
                  case BROWSE_PATHS_ASPECT_NAME:
                    return Pair.of(
                        BROWSE_PATHS_ASPECT_NAME,
                        (RecordTemplate) buildDefaultBrowsePath(opContext, urn));
                  case BROWSE_PATHS_V2_ASPECT_NAME:
                    return Pair.of(
                        BROWSE_PATHS_V2_ASPECT_NAME,
                        (RecordTemplate) buildDefaultBrowsePathV2(opContext, urn, false));
                  case DATA_PLATFORM_INSTANCE_ASPECT_NAME:
                    return DataPlatformInstanceUtils.buildDataPlatformInstance(
                            urn.getEntityType(), entityKeyAspect)
                        .map(
                            aspect ->
                                Pair.of(
                                    DATA_PLATFORM_INSTANCE_ASPECT_NAME, (RecordTemplate) aspect))
                        .orElse(null);
                  default:
                    return null;
                }
              })
          .filter(Objects::nonNull)
          .collect(Collectors.toList());
    }

    return Collections.emptyList();
  }

  /**
   * Builds the default browse path aspects for a subset of well-supported entities.
   *
   * <p>This method currently supports datasets, charts, dashboards, data flows, data jobs, and
   * glossary terms.
   */
  @Nonnull
  public static BrowsePaths buildDefaultBrowsePath(
      @Nonnull OperationContext opContext, final @Nonnull Urn urn) {
    Character dataPlatformDelimiter = getDataPlatformDelimiter(opContext, urn);
    String defaultBrowsePath =
        getDefaultBrowsePath(urn, opContext.getEntityRegistry(), dataPlatformDelimiter);
    StringArray browsePaths = new StringArray();
    browsePaths.add(defaultBrowsePath);
    BrowsePaths browsePathAspect = new BrowsePaths();
    browsePathAspect.setPaths(browsePaths);
    return browsePathAspect;
  }

  /**
   * Builds the default browse path V2 aspects for all entities.
   *
   * <p>This method currently supports datasets, charts, dashboards, and data jobs best. Everything
   * else will have a basic "Default" folder added to their browsePathV2.
   */
  @Nonnull
  public static BrowsePathsV2 buildDefaultBrowsePathV2(
      @Nonnull OperationContext opContext, final @Nonnull Urn urn, boolean useContainerPaths) {
    Character dataPlatformDelimiter = getDataPlatformDelimiter(opContext, urn);
    return getDefaultBrowsePathV2(
        opContext, urn, opContext.getEntityRegistry(), dataPlatformDelimiter, useContainerPaths);
  }

  /** Returns a delimiter on which the name of an asset may be split. */
  private static Character getDataPlatformDelimiter(@Nonnull OperationContext opContext, Urn urn) {
    // Attempt to construct the appropriate Data Platform URN
    Urn dataPlatformUrn = buildDataPlatformUrn(urn, opContext.getEntityRegistry());
    if (dataPlatformUrn != null) {
      // Attempt to resolve the delimiter from Data Platform Info
      DataPlatformInfo dataPlatformInfo = getDataPlatformInfo(opContext, dataPlatformUrn);
      if (dataPlatformInfo != null && dataPlatformInfo.hasDatasetNameDelimiter()) {
        return dataPlatformInfo.getDatasetNameDelimiter().charAt(0);
      }
    }
    // Else, fallback to a default delimiter (period) if one cannot be resolved.
    return '.';
  }

  @Nullable
  private static DataPlatformInfo getDataPlatformInfo(
      @Nonnull OperationContext opContext, Urn urn) {
    try {
      final Aspect aspect =
          opContext
              .getRetrieverContext()
              .getCachingAspectRetriever()
              .getLatestAspectObject(opContext, urn, Constants.DATA_PLATFORM_INFO_ASPECT_NAME);
      if (aspect != null) {
        return new DataPlatformInfo(aspect.data());
      }
    } catch (Exception e) {
      log.warn(String.format("Failed to find Data Platform Info for urn %s", urn));
    }
    return null;
  }

  public static MetadataChangeProposal getProposalFromAspectForDefault(
      String aspectName,
      RecordTemplate aspect,
      RecordTemplate entityKeyAspect,
      MCPItem templateItem) {
    MetadataChangeProposal proposal = new MetadataChangeProposal();
    GenericAspect genericAspect = GenericRecordUtils.serializeAspect(aspect);

    // Set net new fields
    proposal.setAspect(genericAspect);
    proposal.setAspectName(aspectName);
    // already checked existence, default aspects should be changeType CREATE
    proposal.setChangeType(ChangeType.CREATE);
    proposal.setHeaders(
        new StringMap(
            Map.of(
                CreateIfNotExistsValidator.FILTER_EXCEPTION_HEADER,
                CreateIfNotExistsValidator.FILTER_EXCEPTION_VALUE)));

    // Set fields determined from original
    if (templateItem.getSystemMetadata() != null) {
      SystemMetadata systemMetadata = null;
      try {
        systemMetadata = new SystemMetadata(templateItem.getSystemMetadata().copy().data());
      } catch (CloneNotSupportedException e) {
        throw new RuntimeException(e);
      }
      systemMetadata.setVersion(null, SetMode.REMOVE_IF_NULL);
      proposal.setSystemMetadata(systemMetadata);
    }
    if (templateItem.getUrn() != null) {
      proposal.setEntityUrn(templateItem.getUrn());
    }
    if (entityKeyAspect != null) {
      proposal.setEntityKeyAspect(GenericRecordUtils.serializeAspect(entityKeyAspect));
    }
    proposal.setEntityType(templateItem.getUrn().getEntityType());

    return proposal;
  }
}
