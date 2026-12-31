package com.linkedin.gms.factory;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;

import com.linkedin.common.urn.Urn;
import com.linkedin.entity.EntityResponse;
import com.linkedin.gms.factory.common.SystemMetadataServiceFactory;
import com.linkedin.gms.factory.consistency.ConsistencyServiceFactory;
import com.linkedin.gms.factory.datahubusage.DataHubUsageServiceFactory;
import com.linkedin.gms.factory.timeseries.TimeseriesAspectServiceFactory;
import com.linkedin.metadata.aspect.consistency.ConsistencyCheckRegistry;
import com.linkedin.metadata.aspect.consistency.ConsistencyFixRegistry;
import com.linkedin.metadata.aspect.consistency.ConsistencyIssue;
import com.linkedin.metadata.aspect.consistency.ConsistencyService;
import com.linkedin.metadata.aspect.consistency.check.CheckBatchRequest;
import com.linkedin.metadata.aspect.consistency.check.CheckContext;
import com.linkedin.metadata.aspect.consistency.check.ConsistencyCheck;
import com.linkedin.metadata.config.DataHubAppConfiguration;
import com.linkedin.metadata.datahubusage.DataHubUsageService;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.graph.GraphClient;
import com.linkedin.metadata.systemmetadata.SystemMetadataService;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.testng.annotations.Test;

/**
 * An alternate implementation registered under the selector bean names replaces the Elasticsearch
 * one for consumers that inject the interface or the selector name, even where an
 * Elasticsearch-typed bean of the same interface stays registered.
 *
 * <p>Beans are lazy, so only the consumers and the alternates are created. The consistency
 * registries are replaced by empty-dependency ones, so the checks and fixes {@link
 * ConsistencyServiceFactory} scans are not built; the {@code consistencyService} bean itself is the
 * factory's.
 */
public class ReplaceableBackendSeamTest {

  private static final TimeseriesAspectService TIMESERIES = mock(TimeseriesAspectService.class);
  private static final SystemMetadataService SYSTEM_METADATA = mock(SystemMetadataService.class);
  private static final DataHubUsageService USAGE = mock(DataHubUsageService.class);

  @Test
  public void testAlternateBeansReachConsumers() {
    when(SYSTEM_METADATA.countRecords(any(), any())).thenReturn(Optional.of(7L));
    new ApplicationContextRunner()
        .withAllowBeanDefinitionOverriding(true)
        .withBean("entityService", EntityService.class, () -> mock(EntityService.class))
        .withBean("graphClient", GraphClient.class, () -> mock(GraphClient.class))
        .withBean(DataHubAppConfiguration.class, DataHubAppConfiguration::new)
        .withInitializer(
            context ->
                context.addBeanFactoryPostProcessor(
                    beanFactory -> {
                      for (String name : beanFactory.getBeanDefinitionNames()) {
                        beanFactory.getBeanDefinition(name).setLazyInit(true);
                      }
                    }))
        .withPropertyValues(
            "timeseriesAspectService.impl=custom",
            "systemMetadataService.impl=custom",
            "platformAnalytics.usageEvents.impl=custom")
        .withUserConfiguration(
            TimeseriesAspectServiceFactory.class,
            SystemMetadataServiceFactory.class,
            DataHubUsageServiceFactory.class,
            ConsistencyServiceFactory.class,
            AlternateBackends.class,
            ConsistencyRegistries.class,
            Consumers.class)
        .run(
            context -> {
              Consumers.ByType byType = context.getBean(Consumers.ByType.class);
              assertSame(byType.timeseries(), TIMESERIES);
              // elasticSearchSystemMetadataService is still registered; @Primary decides.
              assertSame(byType.systemMetadata(), SYSTEM_METADATA);
              assertSame(byType.usage(), USAGE);

              Consumers.ByName byName = context.getBean(Consumers.ByName.class);
              assertSame(byName.timeseries(), TIMESERIES);
              assertSame(byName.systemMetadata(), SYSTEM_METADATA);

              // The consistency service scans the selected system metadata service.
              ConsistencyService consistency =
                  context.getBean("consistencyService", ConsistencyService.class);
              assertEquals(
                  consistency.countMatching(
                      TestOperationContexts.systemContextNoSearchAuthorization(),
                      CheckBatchRequest.builder().entityType("dataset").build()),
                  Optional.of(7L));
            });
  }

  /** Replaces the factory's registries, which would build every scanned check and fix. */
  @Configuration
  static class ConsistencyRegistries {
    @Bean(name = "genericConsistencyCheckRegistry")
    ConsistencyCheckRegistry genericConsistencyCheckRegistry() {
      return new ConsistencyCheckRegistry(List.of(new DatasetCheck()));
    }

    @Bean(name = "genericConsistencyFixRegistry")
    ConsistencyFixRegistry genericConsistencyFixRegistry() {
      return new ConsistencyFixRegistry(List.of());
    }
  }

  private static class DatasetCheck implements ConsistencyCheck {
    @Override
    @Nonnull
    public String getId() {
      return "seam-dataset-check";
    }

    @Override
    @Nonnull
    public String getName() {
      return "Seam dataset check";
    }

    @Override
    @Nonnull
    public String getDescription() {
      return "Selects datasets";
    }

    @Override
    @Nonnull
    public String getEntityType() {
      return "dataset";
    }

    @Override
    @Nonnull
    public Optional<Set<String>> getRequiredAspects() {
      return Optional.of(Set.of("datasetKey"));
    }

    @Override
    @Nonnull
    public List<ConsistencyIssue> check(
        @Nonnull CheckContext ctx, @Nonnull Map<Urn, EntityResponse> entityResponses) {
      return List.of();
    }
  }

  @Configuration
  static class AlternateBackends {
    @Bean(name = "timeseriesAspectService")
    @Primary
    TimeseriesAspectService timeseriesAspectService() {
      return TIMESERIES;
    }

    @Bean(name = "systemMetadataService")
    @Primary
    SystemMetadataService systemMetadataService() {
      return SYSTEM_METADATA;
    }

    @Bean(name = "dataHubUsageService")
    DataHubUsageService dataHubUsageService() {
      return USAGE;
    }
  }

  @Configuration
  static class Consumers {
    record ByType(
        TimeseriesAspectService timeseries,
        SystemMetadataService systemMetadata,
        DataHubUsageService usage) {}

    record ByName(TimeseriesAspectService timeseries, SystemMetadataService systemMetadata) {}

    @Bean
    ByType byType(
        TimeseriesAspectService timeseries,
        SystemMetadataService systemMetadata,
        DataHubUsageService usage) {
      return new ByType(timeseries, systemMetadata, usage);
    }

    @Bean
    ByName byName(
        @Qualifier("timeseriesAspectService") TimeseriesAspectService timeseries,
        @Qualifier("systemMetadataService") SystemMetadataService systemMetadata) {
      return new ByName(timeseries, systemMetadata);
    }
  }
}
