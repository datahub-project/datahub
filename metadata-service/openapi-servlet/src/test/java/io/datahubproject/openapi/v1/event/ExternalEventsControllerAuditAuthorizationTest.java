package io.datahubproject.openapi.v1.event;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.authorization.AuthorizerChain;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.datahubusage.DataHubUsageService;
import com.linkedin.metadata.datahubusage.ExternalAuditEventsSearchRequest;
import com.linkedin.metadata.datahubusage.ExternalAuditEventsSearchResponse;
import com.linkedin.metadata.models.registry.EntityRegistry;
import io.datahubproject.event.ExternalEventsService;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.datahubproject.openapi.config.GlobalControllerExceptionHandler;
import io.datahubproject.openapi.config.SpringWebConfig;
import io.datahubproject.openapi.config.TracingInterceptor;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Set;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureWebMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultMatcher;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Audit event search returns raw audit records (actors, source IPs, user agents, entity URNs), so
 * it must not be readable with the VIEW_ANALYTICS privilege that every user holds by default.
 *
 * <p>REST API authorization is enabled for each test, as in production, so the real privilege
 * evaluation runs against a mock authorizer that grants only the listed privileges.
 */
@SpringBootTest(classes = {SpringWebConfig.class})
@ComponentScan(basePackages = {"io.datahubproject.openapi.v1.event"})
@Import({
  SpringWebConfig.class,
  TracingInterceptor.class,
  GlobalControllerExceptionHandler.class,
  ExternalEventsControllerAuditAuthorizationTest.AuditAuthorizationTestConfig.class
})
@AutoConfigureWebMvc
@AutoConfigureMockMvc
public class ExternalEventsControllerAuditAuthorizationTest
    extends AbstractTestNGSpringContextTests {

  @Autowired private MockMvc mockMvc;
  @Autowired private AuthorizerChain authorizerChain;
  @Autowired private ObjectMapper objectMapper;
  @MockitoBean private ConfigurationProvider configurationProvider;
  @MockitoBean private ExternalEventsService eventsService;
  @MockitoBean private SystemTelemetryContext systemTelemetryContext;
  @MockitoBean private DataHubUsageService dataHubUsageService;

  private boolean previousRestApiAuthorization;

  @BeforeMethod
  public void setup() throws Exception {
    // The flag is static and shared by every test class in this JVM, so restore it afterwards.
    previousRestApiAuthorization = AuthUtil.isRestApiAuthorizationEnabled();
    setRestApiAuthorizationEnabled(true);
    when(dataHubUsageService.externalAuditEventsSearch(
            any(OperationContext.class), any(ExternalAuditEventsSearchRequest.class)))
        .thenReturn(
            ExternalAuditEventsSearchResponse.builder()
                .count(0)
                .total(0)
                .usageEvents(List.of())
                .build());
  }

  @AfterMethod(alwaysRun = true)
  public void restore() throws Exception {
    setRestApiAuthorizationEnabled(previousRestApiAuthorization);
    grantOnly(null);
  }

  @Test
  public void testViewAnalyticsAloneIsDenied() throws Exception {
    actAs("audit-view-analytics-only");
    grantOnly(Set.of("VIEW_ANALYTICS"));
    searchAuditEvents(status().isForbidden());
    verify(dataHubUsageService, never()).externalAuditEventsSearch(any(), any());
  }

  @Test
  public void testGetAnalyticsIsAllowed() throws Exception {
    actAs("audit-get-analytics");
    grantOnly(Set.of(PoliciesConfig.GET_ANALYTICS_PRIVILEGE.getType()));
    searchAuditEvents(status().isOk());
  }

  @Test
  public void testManageSystemOperationsIsAllowed() throws Exception {
    actAs("audit-system-operations");
    grantOnly(Set.of(PoliciesConfig.MANAGE_SYSTEM_OPERATIONS_PRIVILEGE.getType()));
    searchAuditEvents(status().isOk());
  }

  private void searchAuditEvents(ResultMatcher expectedStatus) throws Exception {
    mockMvc
        .perform(
            MockMvcRequestBuilders.post("/openapi/v1/events/audit/search")
                .content(
                    objectMapper.writeValueAsString(
                        ExternalAuditEventsSearchRequest.builder().build()))
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(expectedStatus);
  }

  private static void setRestApiAuthorizationEnabled(boolean enabled) throws Exception {
    Field field = AuthUtil.class.getDeclaredField("isRestApiAuthorizationEnabled");
    field.setAccessible(true);
    field.setBoolean(null, enabled);
  }

  /**
   * Authorization decisions are cached per session actor, so each scenario runs as its own actor to
   * keep the mock authorizer's answers from leaking between tests.
   */
  private static void actAs(String userId) {
    AuthenticationContext.setAuthentication(
        new Authentication(new Actor(ActorType.USER, userId), ""));
  }

  /** Grants only the given privileges; {@code null} allows everything. */
  private void grantOnly(Set<String> privileges) {
    doAnswer(
            invocation -> {
              AuthorizationRequest request = invocation.getArgument(0);
              boolean allowed =
                  privileges == null
                      || (request != null && privileges.contains(request.getPrivilege()));
              return new AuthorizationResult(
                  request,
                  allowed ? AuthorizationResult.Type.ALLOW : AuthorizationResult.Type.DENY,
                  "");
            })
        .when(authorizerChain)
        .authorize(any());
  }

  @TestConfiguration
  public static class AuditAuthorizationTestConfig {

    @Bean
    public ObjectMapper objectMapper() {
      return new ObjectMapper();
    }

    @Bean(name = "systemOperationContext")
    public OperationContext systemOperationContext() {
      return TestOperationContexts.systemContextNoSearchAuthorization();
    }

    @Bean("entityRegistry")
    @Primary
    public EntityRegistry entityRegistry(
        @Qualifier("systemOperationContext") final OperationContext testOperationContext) {
      return testOperationContext.getEntityRegistry();
    }

    @Bean
    @Primary
    public AuthorizerChain authorizerChain() {
      return mock(AuthorizerChain.class);
    }
  }
}
