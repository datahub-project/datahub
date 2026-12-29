package com.linkedin.metadata.recommendation.candidatesource;

import com.linkedin.metadata.Constants;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.recommendation.RecommendationContent;
import com.linkedin.metadata.recommendation.RecommendationRenderType;
import com.linkedin.metadata.recommendation.RecommendationRequestContext;
import com.linkedin.metadata.recommendation.ScenarioType;
import com.linkedin.metadata.search.EntitySearchService;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class TopPlatformsSource extends EntitySearchAggregationSource {

  private static final String PLATFORM = "platform";

  /** Warn about an unresolved default search list once, not on every home page load. */
  private static final AtomicBoolean UNRESOLVED_DEFAULTS_WARNED = new AtomicBoolean(false);

  /**
   * Entity types with a {@code platform} search field, from the entity registry. At request time
   * this is narrowed to the default search entity types, see {@link
   * #getPlatformEntityNames(OperationContext)}.
   */
  private final Set<String> platformEntityTypes;

  public TopPlatformsSource(
      EntitySearchService entitySearchService,
      EntityService<?> entityService,
      EntityRegistry entityRegistry) {
    super(entityService, entitySearchService, entityRegistry);
    this.platformEntityTypes = getPlatformEntityTypes(entityRegistry);
  }

  /**
   * Entity types left out even though they have a platform. GraphQL search adds default filters to
   * these types (for documents: published only, showInGlobalContext), which this aggregation does
   * not apply, so a tile would count assets its click-through search hides.
   */
  private static final Set<String> EXCLUDED_ENTITY_TYPES = Set.of(Constants.DOCUMENT_ENTITY_NAME);

  /**
   * Entity types whose search document has a {@code platform} field to aggregate on, minus {@link
   * #EXCLUDED_ENTITY_TYPES}.
   */
  static Set<String> getPlatformEntityTypes(@Nonnull EntityRegistry entityRegistry) {
    return entityRegistry.getEntitySpecs().values().stream()
        .filter(spec -> !EXCLUDED_ENTITY_TYPES.contains(spec.getName()))
        .filter(
            spec ->
                spec.getSearchableFieldSpecs().stream()
                    .anyMatch(
                        field -> PLATFORM.equals(field.getSearchableAnnotation().getFieldName())))
        .map(EntitySpec::getName)
        .collect(Collectors.toUnmodifiableSet());
  }

  @Override
  public String getTitle() {
    return "Platforms";
  }

  @Override
  public String getModuleId() {
    return "Platforms";
  }

  @Override
  public RecommendationRenderType getRenderType() {
    return RecommendationRenderType.PLATFORM_SEARCH_LIST;
  }

  @Override
  public boolean isEligible(
      @Nonnull OperationContext opContext, @Nonnull RecommendationRequestContext requestContext) {
    return requestContext.getScenario() == ScenarioType.HOME;
  }

  @Override
  public List<RecommendationContent> getRecommendations(
      @Nonnull OperationContext opContext,
      @Nullable RecommendationRequestContext requestContext,
      @Nullable Filter filter) {
    // An empty entity list makes the aggregation count every entity type, so skip it instead.
    if (getPlatformEntityNames(opContext).isEmpty()) {
      return Collections.emptyList();
    }
    return super.getRecommendations(opContext, requestContext, filter);
  }

  @Override
  protected List<String> getEntityNames(
      @Nonnull OperationContext opContext, EntityRegistry entityRegistry) {
    return getPlatformEntityNames(opContext);
  }

  /**
   * Only count entity types that default search returns. A platform tile opens a search with just a
   * platform filter, so counting a type outside the default search types would show assets on the
   * tile that the click-through search cannot find. An unresolved default list is treated as empty,
   * matching how GraphQL search resolves it.
   */
  private List<String> getPlatformEntityNames(@Nonnull OperationContext opContext) {
    final List<String> defaultSearchEntityNames =
        opContext.getSearchContext().getDefaultSearchEntityNames();
    if (defaultSearchEntityNames == null) {
      if (UNRESOLVED_DEFAULTS_WARNED.compareAndSet(false, true)) {
        log.warn(
            "Default search entity types were not resolved onto SearchContext; the Platforms"
                + " module has no entity types to count. Ensure"
                + " elasticsearch.search.defaultEntityTypes is configured.");
      }
      return Collections.emptyList();
    }
    return defaultSearchEntityNames.stream()
        .filter(platformEntityTypes::contains)
        .distinct()
        .collect(Collectors.toList());
  }

  @Override
  protected String getSearchFieldName() {
    return PLATFORM;
  }

  @Override
  protected int getMaxContent() {
    return 40;
  }

  @Override
  protected boolean isValueUrn() {
    return true;
  }

  // Note: we intentionally do NOT override getValidCandidateUrns to require a logoUrl. A platform
  // with ingested assets but no dataPlatformInfo/logoUrl (e.g. a connector whose platform is not
  // yet in the data-platforms bootstrap seed) must still surface here — the UI renders a default
  // platform icon when a logo is missing. Filtering on logoUrl silently hid such platforms from
  // the home page even though they were searchable. The base implementation's existence check is
  // the only validation we want.
}
