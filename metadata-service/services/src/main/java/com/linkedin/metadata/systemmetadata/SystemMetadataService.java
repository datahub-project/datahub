package com.linkedin.metadata.systemmetadata;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.config.SystemMetadataServiceConfig;
import com.linkedin.metadata.run.AspectRowSummary;
import com.linkedin.metadata.run.IngestionRunSummary;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.opensearch.client.tasks.GetTaskResponse;

public interface SystemMetadataService {

  SystemMetadataServiceConfig getSystemMetadataServiceConfig();

  /**
   * Deletes a specific aspect from the system metadata service.
   *
   * @param opContext per-event operation context
   * @param urn the urn of the entity
   * @param aspect the aspect to delete
   */
  void deleteAspect(@Nonnull OperationContext opContext, String urn, String aspect);

  Optional<GetTaskResponse> getTaskStatus(
      @Nonnull OperationContext opContext, @Nonnull String nodeId, long taskId);

  void deleteUrn(@Nonnull OperationContext opContext, String finalOldUrn);

  void setDocStatus(@Nonnull OperationContext opContext, String urn, boolean removed);

  void insert(
      @Nonnull OperationContext opContext,
      @Nullable SystemMetadata systemMetadata,
      String urn,
      String aspect);

  List<AspectRowSummary> findByRunId(
      @Nonnull OperationContext opContext,
      String runId,
      boolean includeSoftDeleted,
      int from,
      @Nullable Integer size);

  /**
   * Up to {@code size} of the run's rows in (urn, aspect) order, starting after {@code after}, or
   * from the first row when it is null. Pass the last row of one page to get the next: a row that
   * is still in the index is never returned twice, unlike paging with {@code from}.
   */
  List<AspectRowSummary> findByRunIdAfter(
      @Nonnull OperationContext opContext,
      String runId,
      boolean includeSoftDeleted,
      @Nullable AspectRowSummary after,
      @Nullable Integer size);

  List<AspectRowSummary> findByUrn(
      @Nonnull OperationContext opContext,
      String urn,
      boolean includeSoftDeleted,
      int from,
      @Nullable Integer size);

  List<AspectRowSummary> findByParams(
      @Nonnull OperationContext opContext,
      Map<String, String> systemMetaParams,
      boolean includeSoftDeleted,
      int from,
      @Nullable Integer size);

  List<AspectRowSummary> findByRegistry(
      @Nonnull OperationContext opContext,
      String registryName,
      String registryVersion,
      boolean includeSoftDeleted,
      int from,
      @Nullable Integer size);

  List<IngestionRunSummary> listRuns(
      @Nonnull OperationContext opContext,
      Integer pageOffset,
      Integer pageSize,
      boolean includeSoftDeleted);

  List<AspectRowSummary> findAspectsByUrn(
      @Nonnull OperationContext opContext,
      @Nonnull Urn urn,
      @Nonnull List<String> aspects,
      boolean includeSoftDeleted);

  default void configure() {}

  void clear(@Nonnull OperationContext opContext);

  /**
   * Returns raw elasticsearch documents
   *
   * @param opContext operation context
   * @param urnAspects the map of urns to aspect names
   * @return map of urns, aspect names, to raw elasticsearch documents
   */
  Map<Urn, Map<String, Map<String, Object>>> raw(
      OperationContext opContext, Map<String, Set<String>> urnAspects);

  /**
   * Count entities for a single registry key aspect, split by active vs soft-deleted system
   * metadata documents.
   */
  @Nonnull
  KeyAspectCount countByKeyAspect(
      @Nonnull OperationContext opContext, @Nonnull String keyAspectName);

  /**
   * Count entities for multiple registry key aspects in one query, split by active vs soft-deleted.
   */
  @Nonnull
  Map<String, KeyAspectCount> countByKeyAspects(
      @Nonnull OperationContext opContext, @Nonnull List<String> keyAspectNames);

  /**
   * Returns one page of the records the request selects. Entity consistency checks use this to
   * discover entities, so an implementation that replaces the {@code systemMetadataService} bean
   * needs it for those checks to work.
   *
   * <p>The default throws {@link UnsupportedOperationException}: without it, consistency checks
   * fail on their first scroll rather than report results. Consistency checks do not retry that
   * exception.
   *
   * @throws RuntimeException when the store cannot answer. A failed read must not be returned as an
   *     empty page, which would end the scan early.
   */
  @Nonnull
  default SystemMetadataScrollResult scrollRecords(
      @Nonnull OperationContext opContext, @Nonnull SystemMetadataScrollRequest request) {
    throw new UnsupportedOperationException(
        getClass().getName()
            + " does not support scrolling system metadata records, which entity consistency"
            + " checks require");
  }

  /**
   * Counts the records the request selects ({@code scrollId} and {@code batchSize} are ignored).
   * Used for progress estimates by entity consistency checks, which continue without a total when
   * it is empty.
   *
   * <p>The default returns empty, so an implementation that cannot count still supports the checks,
   * without progress estimates.
   *
   * @return the count, or empty when it cannot be obtained
   */
  @Nonnull
  default Optional<Long> countRecords(
      @Nonnull OperationContext opContext, @Nonnull SystemMetadataScrollRequest request) {
    return Optional.empty();
  }
}
