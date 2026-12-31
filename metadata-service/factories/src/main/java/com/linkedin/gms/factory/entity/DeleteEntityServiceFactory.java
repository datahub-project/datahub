package com.linkedin.gms.factory.entity;

import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.metadata.entity.DeleteEntityService;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.EntityServiceFormReferenceWriter;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.metadata.utils.objectstorage.ObjectStorageClient;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

@Configuration
@Import({EntityServiceFactory.class})
public class DeleteEntityServiceFactory {
  @Autowired
  @Qualifier("entityService")
  private EntityService<?> _entityService;

  @Autowired
  @Qualifier("graphService")
  private GraphService _graphService;

  @Autowired
  @Qualifier("entitySearchService")
  private EntitySearchService _entitySearchService;

  @Autowired(required = false)
  @Qualifier("objectStorageClient")
  @Nullable
  private ObjectStorageClient _objectStorageClient;

  @Autowired(required = false)
  @Nullable
  private MetricUtils _metricUtils;

  @Autowired
  @Qualifier("configurationProvider")
  private ConfigurationProvider _configurationProvider;

  @Value("${entityService.deleteReferenceWriteLimit:3}")
  private int _deleteReferenceWriteLimit;

  @Value("${hardDelete.dependents-in-request-limit:100}")
  private int _dependentsInRequestLimit;

  @Value("${hardDelete.delete-dependents-enabled:true}")
  private boolean _deleteDependentsEnabled;

  @Value("${hardDelete.delete-columns-enabled:false}")
  private boolean _deleteColumnsEnabled;

  @Bean(name = "deleteEntityService")
  @Nonnull
  protected DeleteEntityService createDeleteEntityService() {
    return DeleteEntityService.builder()
        .entityService(_entityService)
        .graphService(_graphService)
        .searchService(_entitySearchService)
        .objectStorageClient(_objectStorageClient)
        .metricUtils(_metricUtils)
        .conditionalReferenceWrites(_configurationProvider.getFeatureFlags().isReliableHardDelete())
        .conditionalWriteLimit(_deleteReferenceWriteLimit)
        .dependentDeleteLimit(_dependentsInRequestLimit)
        .deleteDependentsEnabled(_deleteDependentsEnabled)
        .deleteColumnsEnabled(_deleteColumnsEnabled)
        .formReferenceWriter(new EntityServiceFormReferenceWriter(_entityService))
        .build();
  }
}
