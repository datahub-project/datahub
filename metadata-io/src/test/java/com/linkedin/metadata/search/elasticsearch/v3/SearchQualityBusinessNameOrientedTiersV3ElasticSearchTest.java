package com.linkedin.metadata.search.elasticsearch.v3;

import com.linkedin.metadata.search.elasticsearch.ElasticSearchSuite;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.search.quality.SearchQualityBusinessNameOrientedTiersV3TestBase;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import io.datahubproject.test.search.config.SearchCommonTestConfiguration;
import io.datahubproject.test.search.config.SearchTestContainerConfiguration;
import lombok.Getter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Import;
import org.testng.annotations.Test;

@Import({
  ElasticSearchSuite.class,
  SearchCommonTestConfiguration.class,
  SearchTestContainerConfiguration.class
})
public class SearchQualityBusinessNameOrientedTiersV3ElasticSearchTest
    extends SearchQualityBusinessNameOrientedTiersV3TestBase {
  @Getter @Autowired private SearchClientShim<?> searchClient;
  @Getter @Autowired private ESBulkProcessor bulkProcessor;

  @Override
  protected String engineName() {
    return "elasticsearch";
  }

  // Redeclared so Gradle's --tests filter sees them. It does not scan TestNG methods
  // inherited from a superclass.
  @Test
  @Override
  public void testExactAsTypedProbes() throws Exception {
    super.testExactAsTypedProbes();
  }

  @Test
  @Override
  public void testBusinessNameOrientedTiersProbes() throws Exception {
    super.testBusinessNameOrientedTiersProbes();
  }

  @Test
  @Override
  public void testFloodProbes() throws Exception {
    super.testFloodProbes();
  }

  @Test
  @Override
  public void testPagingIsStable() throws Exception {
    super.testPagingIsStable();
  }

  @Test
  @Override
  public void testTiersHoldAcrossPages() throws Exception {
    super.testTiersHoldAcrossPages();
  }

  @Test
  @Override
  public void testNameOrderProbes() throws Exception {
    super.testNameOrderProbes();
  }
}
