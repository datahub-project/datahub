package com.linkedin.metadata.search.utils;

import static com.datahub.authorization.AuthUtil.isViewRestrictedEntityType;

import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.authorization.EntityAuthorizationUtils;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResult;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.services.RestrictedService;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class ESAccessControlUtil {
  private ESAccessControlUtil() {}

  /**
   * Given an OperationContext and SearchResult, mark the restricted entities. Currently, the entire
   * entity is marked as restricted using the key aspect name.
   *
   * @param searchResult restricted search result
   */
  public static void restrictSearchResult(
      @Nonnull OperationContext opContext, @Nonnull SearchResult searchResult) {
    final Collection<SearchEntity> kept =
        restrictSearchResult(opContext, searchResult.getEntities());
    if (kept.size() != searchResult.getEntities().size()) {
      searchResult.setEntities(new SearchEntityArray(kept));
    }
  }

  public static Collection<SearchEntity> restrictSearchResult(
      @Nonnull OperationContext opContext, Collection<SearchEntity> searchEntities) {
    if (opContext.getOperationContextConfig().getViewAuthorizationConfiguration().isEnabled()
        && !opContext.isSystemAuth()) {
      final EntityRegistry entityRegistry = Objects.requireNonNull(opContext.getEntityRegistry());
      final RestrictedService restrictedService =
          Objects.requireNonNull(opContext.getServicesRegistryContext()).getRestrictedService();

      if (opContext.getSearchContext().isRestrictedSearch()) {
        for (SearchEntity searchEntity : searchEntities) {
          final String entityType = searchEntity.getEntity().getEntityType();
          final com.linkedin.metadata.models.EntitySpec entitySpec =
              entityRegistry.getEntitySpec(entityType);

          if (isViewRestrictedEntityType(
                  opContext.getOperationContextConfig().getViewAuthorizationConfiguration(),
                  entityType)
              && !EntityAuthorizationUtils.canViewEntity(opContext, searchEntity.getEntity())) {

            // Not authorized && restricted response requested
            if (opContext.getSearchContext().isRestrictedSearch()) {
              // Restrict entity
              searchEntity.setRestrictedAspects(
                  new StringArray(List.of(entitySpec.getKeyAspectName())));

              searchEntity.setEntity(
                  restrictedService.encryptRestrictedUrn(searchEntity.getEntity()));
            }
          }
        }
      } else {
        return dropUnviewableSnapshots(opContext, searchEntities);
      }
    }
    return searchEntities;
  }

  /**
   * A snapshot is authorized as its HEAD, so each snapshot hit is checked individually here.
   * Non-snapshot hits are untouched. Dropping hits after the search has run means a page can come
   * back shorter than requested and totals or facet counts can include snapshots the caller cannot
   * see. In restricted-search mode snapshots are masked like any other hit, not dropped.
   */
  private static Collection<SearchEntity> dropUnviewableSnapshots(
      @Nonnull OperationContext opContext, @Nonnull Collection<SearchEntity> searchEntities) {
    final Set<Urn> snapshots =
        VersionSnapshotMarkers.snapshotsAmong(
            opContext,
            searchEntities.stream().map(SearchEntity::getEntity).collect(Collectors.toList()));
    if (snapshots.isEmpty()) {
      return searchEntities;
    }
    return searchEntities.stream()
        .filter(
            e ->
                !snapshots.contains(e.getEntity())
                    || EntityAuthorizationUtils.canViewEntity(opContext, e.getEntity()))
        .collect(Collectors.toList());
  }

  public static boolean restrictUrn(@Nonnull OperationContext opContext, @Nonnull Urn urn) {
    if (opContext.getOperationContextConfig().getViewAuthorizationConfiguration().isEnabled()
        && !opContext.isSystemAuth()) {
      return !EntityAuthorizationUtils.canViewEntity(opContext, urn);
    }
    return false;
  }
}
