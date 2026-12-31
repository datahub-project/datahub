package io.datahubproject.openapi.delegates;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthUtil;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.metadata.search.elasticsearch.ElasticSearchService;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.openapi.config.OpenAPIAnalyticsTestConfiguration;
import io.datahubproject.openapi.config.SpringWebConfig;
import io.datahubproject.openapi.v2.generated.controller.DatahubUsageEventsApiController;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.testng.annotations.Test;

/**
 * With another usage events implementation the Elasticsearch usage index is no longer written, so
 * the raw query endpoint answers 501 rather than stale or empty results.
 */
@SpringBootTest(
    classes = {SpringWebConfig.class},
    properties = {
      "authorization.restApiAuthorization=true",
      "platformAnalytics.usageEvents.impl=custom"
    })
@ComponentScan(basePackages = {"io.datahubproject.openapi.v2.generated.controller"})
@Import({DatahubUsageEventsImpl.class, OpenAPIAnalyticsTestConfiguration.class, AuthUtil.class})
public class DatahubUsageEventsImplNotImplementedTest extends AbstractTestNGSpringContextTests {

  @Autowired private DatahubUsageEventsApiController analyticsController;

  @Autowired private ElasticSearchService searchService;

  @MockitoBean private ConfigurationProvider configurationProvider;

  @MockitoBean private io.datahubproject.openapi.config.TracingInterceptor tracingInterceptor;

  @Test
  public void testRawIsNotImplementedForAnotherUsageEventsImplementation() throws Exception {
    AuthenticationContext.setAuthentication(
        new Authentication(new Actor(ActorType.USER, "datahub"), ""));

    ResponseEntity<String> response = analyticsController.raw("");

    assertEquals(response.getStatusCode(), HttpStatus.NOT_IMPLEMENTED);
    verify(searchService, never())
        .raw(any(OperationContext.class), anyString(), anyString(), any());
  }
}
