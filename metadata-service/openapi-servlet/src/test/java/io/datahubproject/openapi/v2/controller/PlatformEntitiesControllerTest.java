package io.datahubproject.openapi.v2.controller;

import static org.hamcrest.Matchers.containsString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthorizerChain;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.IngestResult;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.client.CachingEntitySearchService;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.openapi.config.GlobalControllerExceptionHandler;
import io.datahubproject.openapi.test.AuthorizerChainTestSupport;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.stream.Collectors;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class PlatformEntitiesControllerTest {

  private static final String DATASET_URN = "urn:li:dataset:(urn:li:dataPlatform:hive,table,PROD)";

  private MockMvc mockMvc;
  private EntityService<ChangeItemImpl> entityService;
  private AuthorizerChain authorizerChain;
  private MockedStatic<AuthenticationContext> authContextMock;

  @BeforeMethod
  @SuppressWarnings("unchecked")
  public void setup() {
    entityService = mock(EntityService.class);
    authorizerChain = mock(AuthorizerChain.class);
    AuthorizerChainTestSupport.stubAllowAllPaths(authorizerChain);

    Authentication authentication = mock(Authentication.class);
    when(authentication.getActor()).thenReturn(TestOperationContexts.TEST_USER_AUTH.getActor());
    authContextMock = Mockito.mockStatic(AuthenticationContext.class);
    authContextMock.when(AuthenticationContext::getAuthentication).thenReturn(authentication);

    useContext(TestOperationContexts.systemContextNoSearchAuthorization());
  }

  private void useContext(OperationContext systemOperationContext) {
    PlatformEntitiesController controller =
        new PlatformEntitiesController(
            systemOperationContext,
            entityService,
            mock(CachingEntitySearchService.class),
            new ObjectMapper(),
            authorizerChain);
    mockMvc =
        MockMvcBuilders.standaloneSetup(controller)
            .setControllerAdvice(new GlobalControllerExceptionHandler())
            .build();
  }

  @AfterMethod
  public void tearDown() {
    authContextMock.close();
  }

  @Test
  public void testValidUpsertReturnsCreated() throws Exception {
    when(entityService.ingestProposal(any(), any(AspectsBatch.class), anyBoolean()))
        .thenReturn(
            List.of(
                IngestResult.builder()
                    .urn(UrnUtils.getUrn(DATASET_URN))
                    .sqlCommitted(true)
                    .build()));

    postProposal("UPSERT", "status").andExpect(status().isCreated());
  }

  @Test
  public void testUnsupportedChangeTypeReturnsBadRequest() throws Exception {
    postProposal("DELETE", "status").andExpect(status().isBadRequest());
    verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
  }

  @Test
  public void testUnknownAspectReturnsUnprocessableEntity() throws Exception {
    postProposal("UPSERT", "notARealAspect").andExpect(status().isUnprocessableEntity());
    verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
  }

  @Test
  public void testRequestLogIdentifiesProposalsWithoutTheirAspects() throws Exception {
    Logger logger = (Logger) LoggerFactory.getLogger(PlatformEntitiesController.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    try {
      mockMvc.perform(
          post("/openapi/v2/platform/entities/v1/")
              .contentType(MediaType.APPLICATION_JSON)
              .content(
                  "[{\"entityType\":\"dataset\",\"entityUrn\":\""
                      + DATASET_URN
                      + "\",\"changeType\":\"UPSERT\",\"aspectName\":\"datasetProperties\","
                      + "\"aspect\":{\"value\":{\"__type\":\"DatasetProperties\","
                      + "\"description\":\"aspect-content\"},"
                      + "\"contentType\":\"application/json\"}}]"));
    } finally {
      logger.detachAppender(appender);
    }

    String logged =
        appender.list.stream()
            .map(ILoggingEvent::getFormattedMessage)
            .collect(Collectors.joining("\n"));
    assertTrue(logged.contains(DATASET_URN), logged);
    assertTrue(logged.contains("datasetProperties"), logged);
    assertFalse(logged.contains("aspect-content"), logged);
  }

  /**
   * A write or delete of a retired aspect is rejected with a 400 that says it was retired; a delete
   * isn't skipped and reported done, as the batch builder does for queue consumers.
   */
  @Test
  public void testRetiredAspectWriteAndDeleteAreRejected() throws Exception {
    EntityRegistry registry = spy(TestOperationContexts.defaultEntityRegistry());
    doReturn(RetiredNamesForTests.TOMBSTONE).when(registry).getRetiredNames();
    useContext(TestOperationContexts.systemContextNoSearchAuthorization(registry));

    postProposal("UPSERT", RetiredNamesForTests.RETIRED_ASPECT)
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.message", containsString("retired")));
    postProposal("DELETE", RetiredNamesForTests.RETIRED_ASPECT)
        .andExpect(status().isBadRequest())
        .andExpect(
            jsonPath(
                "$.message",
                containsString(
                    "SYSTEM_UPDATE_DELETE_RETIRED_ENTITIES_IMMEDIATE_DELETE_TOMBSTONES")));
    verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
  }

  private ResultActions postProposal(String changeType, String aspectName) throws Exception {
    String body =
        String.format(
            "[{\"entityType\":\"dataset\",\"entityUrn\":\"%s\",\"changeType\":\"%s\","
                + "\"aspectName\":\"%s\",\"aspect\":{\"value\":{\"__type\":\"Status\",\"removed\":true},"
                + "\"contentType\":\"application/json\"}}]",
            DATASET_URN, changeType, aspectName);
    return mockMvc.perform(
        post("/openapi/v2/platform/entities/v1/")
            .contentType(MediaType.APPLICATION_JSON)
            .content(body));
  }
}
