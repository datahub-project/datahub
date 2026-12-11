package com.linkedin.gms.factory.entity.update.indices;

import com.linkedin.gms.factory.common.StructuredPropertyGraphEdges;
import com.linkedin.gms.factory.entity.versioning.VersionSnapshotPolicyFactory;
import com.linkedin.gms.factory.search.ElasticSearchServiceFactory;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.search.elasticsearch.ElasticSearchService;
import com.linkedin.metadata.service.TimeseriesWriteThrottleCache;
import com.linkedin.metadata.service.UpdateGraphIndicesService;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.service.UpdateIndicesStrategy;
import com.linkedin.metadata.systemmetadata.SystemMetadataService;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

@Slf4j
@Configuration
@Import({ElasticSearchServiceFactory.class, VersionSnapshotPolicyFactory.class})
public class UpdateIndicesServiceFactory {

  @Value("${featureFlags.searchServiceDiffModeEnabled}")
  private boolean searchDiffMode;

  @Value("${structuredProperties.enabled}")
  private boolean structuredPropertiesHookEnabled;

  @Value("${structuredProperties.writeEnabled}")
  private boolean structuredPropertiesWriteEnabled;

  @Value("${featureFlags.graphServiceDiffModeEnabled}")
  private boolean graphDiffMode;

  @Value("${elasticsearch.search.graph.graphStatusEnabled}")
  private boolean graphStatusEnabled;

  @Value("${featureFlags.structuredPropertyGraphEdgesEnabled}")
  private boolean structuredPropertyGraphEdgesFlag;

  @Value("${graphService.type:elasticsearch}")
  private String graphServiceType;
  /**
   * The version snapshot policy the graph reads for the relationships a snapshot keeps to other
   * snapshots. Without it, snapshots keep only their VersionOf edges.
   */
  @Nullable
  private static VersionSnapshotRules snapshotRules(
      @Nonnull ObjectProvider<VersionSnapshotRules> provider) {
    final VersionSnapshotRules rules = provider.getIfAvailable();
    if (rules == null) {
      log.warn(
          "No version snapshot policy is available; version snapshots keep only VersionOf edges in"
              + " the graph");
    }
    return rules;
  }

  /** Creates a collection of UpdateIndicesStrategy instances based on Spring beans. */
  private Collection<UpdateIndicesStrategy> createStrategies(
      @Qualifier("updateIndicesV2Strategy") @Nullable UpdateIndicesStrategy v2Strategy,
      @Qualifier("updateIndicesV3Strategy") @Nullable UpdateIndicesStrategy v3Strategy,
      @Qualifier("updateIndicesUpgradeStrategy") @Nullable UpdateIndicesStrategy upgradeStrategy) {

    Collection<UpdateIndicesStrategy> strategies = new ArrayList<>();

    if (v2Strategy != null) {
      strategies.add(v2Strategy);
    }

    if (v3Strategy != null) {
      strategies.add(v3Strategy);
    }

    if (upgradeStrategy != null) {
      strategies.add(upgradeStrategy);
    }

    List<String> strategyNames =
        strategies.stream().map(strategy -> strategy.getClass().getSimpleName()).toList();

    log.info(
        "UpdateIndicesService strategies: {}",
        strategyNames.isEmpty() ? "None" : String.join(", ", strategyNames));

    return strategies;
  }

  /*
  When restli mode the EntityService is not available. Wire in an AspectRetriever here instead
  based on the entity client
  */
  @Bean
  @ConditionalOnProperty(name = "entityClient.impl", havingValue = "restli")
  public UpdateIndicesService searchIndicesServiceNonGMS(
      GraphService graphService,
      ElasticSearchService entitySearchService,
      SystemMetadataService systemMetadataService,
      TimeseriesWriteThrottleCache timeseriesWriteThrottleCache,
      @Value("#{'${featureFlags.fineGrainedLineageNotAllowedForPlatforms}'.split(',')}")
          final List<String> fineGrainedLineageNotAllowedForPlatforms,
      @Qualifier("updateIndicesV2Strategy") @Nullable UpdateIndicesStrategy v2Strategy,
      @Qualifier("updateIndicesV3Strategy") @Nullable UpdateIndicesStrategy v3Strategy,
      @Qualifier("updateIndicesUpgradeStrategy") @Nullable UpdateIndicesStrategy upgradeStrategy,
      @Qualifier("versionSnapshotRules") final ObjectProvider<VersionSnapshotRules> snapshotRules) {

    Collection<UpdateIndicesStrategy> strategies =
        createStrategies(v2Strategy, v3Strategy, upgradeStrategy);

    return new UpdateIndicesService(
        new UpdateGraphIndicesService(
            graphService,
            graphDiffMode,
            graphStatusEnabled,
            StructuredPropertyGraphEdges.enabled(
                structuredPropertyGraphEdgesFlag, graphServiceType),
            fineGrainedLineageNotAllowedForPlatforms,
            snapshotRules(snapshotRules)),
        entitySearchService,
        systemMetadataService,
        strategies,
        timeseriesWriteThrottleCache,
        searchDiffMode,
        structuredPropertiesHookEnabled,
        structuredPropertiesWriteEnabled);
  }

  @Bean
  @ConditionalOnProperty(name = "entityClient.impl", havingValue = "java", matchIfMissing = true)
  public UpdateIndicesService searchIndicesServiceGMS(
      final GraphService graphService,
      final ElasticSearchService entitySearchService,
      final SystemMetadataService systemMetadataService,
      final EntityService<?> entityService,
      final TimeseriesWriteThrottleCache timeseriesWriteThrottleCache,
      @Value("#{'${featureFlags.fineGrainedLineageNotAllowedForPlatforms}'.split(',')}")
          final List<String> fineGrainedLineageNotAllowedForPlatforms,
      @Qualifier("updateIndicesV2Strategy") @Nullable UpdateIndicesStrategy v2Strategy,
      @Qualifier("updateIndicesV3Strategy") @Nullable UpdateIndicesStrategy v3Strategy,
      @Qualifier("updateIndicesUpgradeStrategy") @Nullable UpdateIndicesStrategy upgradeStrategy,
      @Qualifier("versionSnapshotRules") final ObjectProvider<VersionSnapshotRules> snapshotRules) {

    Collection<UpdateIndicesStrategy> strategies =
        createStrategies(v2Strategy, v3Strategy, upgradeStrategy);

    UpdateIndicesService updateIndicesService =
        new UpdateIndicesService(
            new UpdateGraphIndicesService(
                graphService,
                graphDiffMode,
                graphStatusEnabled,
                StructuredPropertyGraphEdges.enabled(
                    structuredPropertyGraphEdgesFlag, graphServiceType),
                fineGrainedLineageNotAllowedForPlatforms,
                snapshotRules(snapshotRules)),
            entitySearchService,
            systemMetadataService,
            strategies,
            timeseriesWriteThrottleCache,
            searchDiffMode,
            structuredPropertiesHookEnabled,
            structuredPropertiesWriteEnabled);

    entityService.setUpdateIndicesService(updateIndicesService);

    return updateIndicesService;
  }
}
