package io.datahubproject.test.systemmetadata;

import static org.mockito.Mockito.mock;

import com.linkedin.metadata.config.SystemMetadataServiceConfig;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.systemmetadata.ESSystemMetadataDAO;
import com.linkedin.metadata.systemmetadata.ElasticSearchSystemMetadataService;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import javax.annotation.Nonnull;

public final class SystemMetadataServiceTestUtils {

  private SystemMetadataServiceTestUtils() {}

  /**
   * The Elasticsearch system metadata service over {@code dao}, typically a mock: tests that stub
   * or verify DAO calls then exercise the service's real mapping to and from the index.
   */
  @Nonnull
  public static ElasticSearchSystemMetadataService elasticSearchService(
      @Nonnull ESSystemMetadataDAO dao) {
    return new ElasticSearchSystemMetadataService(
        mock(ESBulkProcessor.class),
        mock(IndexConvention.class),
        dao,
        mock(ESIndexBuilder.class),
        "md5",
        SystemMetadataServiceConfig.builder().build());
  }
}
