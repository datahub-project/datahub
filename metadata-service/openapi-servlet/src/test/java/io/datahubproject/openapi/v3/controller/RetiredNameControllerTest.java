package io.datahubproject.openapi.v3.controller;

import static com.linkedin.metadata.utils.RetiredNamesForTests.CHART_URN;
import static com.linkedin.metadata.utils.RetiredNamesForTests.DATASET_URN;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ASPECT;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ASPECT_ENTITY_TYPE;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_TYPE;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_URN;
import static org.hamcrest.Matchers.containsString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static org.testng.Assert.assertTrue;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthorizerChain;
import com.datahub.context.OperationFingerprint;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.gms.factory.entity.versioning.EntityVersioningServiceFactory;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.validation.RetiredEntityReferenceValidator;
import com.linkedin.metadata.entity.EntityServiceImpl;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.UnknownDataHandlingModes;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.datahubproject.openapi.config.GlobalControllerExceptionHandler;
import io.datahubproject.openapi.config.SpringWebConfig;
import io.datahubproject.openapi.config.TracingInterceptor;
import io.datahubproject.openapi.controller.GenericEntitiesController;
import io.datahubproject.openapi.test.AuthorizerChainTestSupport;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.List;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureWebMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The v2 and v3 entity APIs with a registry that retired an entity type and an aspect: a write of
 * either is rejected with a 400, a read is answered 404, and a delete is rejected with a 400 that
 * names the cleanup setting, whatever unknown-data tolerance says.
 */
@SpringBootTest(classes = {SpringWebConfig.class})
@Import({
  SpringWebConfig.class,
  TracingInterceptor.class,
  EntityController.class,
  io.datahubproject.openapi.v2.controller.EntityController.class,
  io.datahubproject.openapi.v2.controller.TimeseriesController.class,
  RetiredNameControllerTest.RetiredNameControllerTestConfig.class,
  EntityVersioningServiceFactory.class,
  GlobalControllerExceptionHandler.class,
})
@AutoConfigureWebMvc
@AutoConfigureMockMvc
public class RetiredNameControllerTest extends AbstractTestNGSpringContextTests {

  private static final String CHART_INFO_VALUE =
      "{\"title\":\"title\",\"description\":\"description\",\"lastModified\":{}}";

  private static final String OWNERSHIP_VALUE =
      String.format("{\"owners\":[{\"owner\":\"%s\",\"type\":\"DATAOWNER\"}]}", RETIRED_ENTITY_URN);

  @Autowired private MockMvc mockMvc;
  @Autowired private AuthorizerChain authorizerChain;
  @Autowired private EntityRegistry entityRegistry;

  @Autowired
  @Qualifier("testAspectRetriever")
  private AspectRetriever testAspectRetriever;

  @MockitoBean private ConfigurationProvider configurationProvider;
  @MockitoBean private EntityServiceImpl mockEntityService;
  @MockitoBean private SearchService mockSearchService;
  @MockitoBean private TimeseriesAspectService mockTimeseriesAspectService;
  @MockitoBean private SystemTelemetryContext systemTelemetryContext;

  @MockitoBean(name = "versionSnapshotRules")
  private VersionSnapshotRules versionSnapshotRules;

  @BeforeMethod
  public void setup() {
    reset(mockEntityService, mockTimeseriesAspectService, testAspectRetriever, authorizerChain);
    AuthorizerChainTestSupport.stubAllowAllPaths(authorizerChain);
    when(testAspectRetriever.getEntityRegistry()).thenReturn(entityRegistry);
    Authentication authentication = mock(Authentication.class);
    when(authentication.getActor()).thenReturn(new Actor(ActorType.USER, "datahub"));
    AuthenticationContext.setAuthentication(authentication);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @DataProvider
  public Object[][] versionsAndModes() {
    List<Object[]> cases = new ArrayList<>();
    for (String version : List.of("v2", "v3")) {
      for (Object[] mode : UnknownDataHandlingModes.modes()) {
        cases.add(new Object[] {version, mode[0]});
      }
    }
    return cases.toArray(new Object[0][]);
  }

  @Test(dataProvider = "versionsAndModes")
  public void testReadOfRetiredNameIsNotFound(String version, UnknownDataHandlingModes.Mode mode)
      throws Exception {
    mode.use();

    for (String path :
        List.of(
            entityPath(version, RETIRED_ENTITY_TYPE, RETIRED_ENTITY_URN),
            aspectPath(version, RETIRED_ENTITY_TYPE, RETIRED_ENTITY_URN, "status"),
            aspectPath(version, RETIRED_ASPECT_ENTITY_TYPE, DATASET_URN, RETIRED_ASPECT))) {
      expectRetiredNotFound(
              mockMvc.perform(MockMvcRequestBuilders.get(path).accept(MediaType.APPLICATION_JSON)))
          .andExpect(jsonPath("$.error", containsString("retired")));
      expectRetiredNotFound(mockMvc.perform(MockMvcRequestBuilders.head(path)));
    }
    expectRetiredNotFound(
            mockMvc.perform(
                MockMvcRequestBuilders.get(entitiesPath(version, RETIRED_ENTITY_TYPE))
                    .accept(MediaType.APPLICATION_JSON)))
        .andExpect(jsonPath("$.error", containsString("retired")));
    verifyNoInteractions(mockEntityService, mockTimeseriesAspectService, mockSearchService);
  }

  @Test(dataProvider = "versionsAndModes")
  public void testWriteOfRetiredNameIsRejected(String version, UnknownDataHandlingModes.Mode mode)
      throws Exception {
    mode.use();

    for (String path :
        List.of(
            aspectPath(version, RETIRED_ENTITY_TYPE, RETIRED_ENTITY_URN, "status"),
            aspectPath(version, RETIRED_ASPECT_ENTITY_TYPE, DATASET_URN, RETIRED_ASPECT))) {
      expectRejectedAsRetired(
          mockMvc.perform(
              MockMvcRequestBuilders.post(path)
                  .contentType(MediaType.APPLICATION_JSON)
                  .content("{\"value\":{}}")));
      expectRejectedAsRetired(
          mockMvc.perform(
              MockMvcRequestBuilders.patch(path)
                  .contentType("application/json-patch+json")
                  .content("{\"patch\":[]}")));
    }
    expectRejectedAsRetired(
        mockMvc.perform(
            MockMvcRequestBuilders.post(entitiesPath(version, RETIRED_ENTITY_TYPE))
                .contentType(MediaType.APPLICATION_JSON)
                .content("[]")));
    expectRejectedAsRetired(
        mockMvc.perform(
            MockMvcRequestBuilders.post(entitiesPath(version, RETIRED_ASPECT_ENTITY_TYPE))
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                    entityList(
                        version,
                        DATASET_URN,
                        RETIRED_ASPECT,
                        "{\"value\":" + CHART_INFO_VALUE + "}"))));

    verify(mockEntityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testEntityPatchOfRetiredNameIsRejected(UnknownDataHandlingModes.Mode mode)
      throws Exception {
    mode.use();

    expectRejectedAsRetired(
        mockMvc.perform(
            MockMvcRequestBuilders.patch(entitiesPath("v3", RETIRED_ENTITY_TYPE))
                .contentType("application/json-patch+json")
                .content("[]")));
    expectRejectedAsRetired(
        mockMvc.perform(
            MockMvcRequestBuilders.patch(entitiesPath("v3", RETIRED_ASPECT_ENTITY_TYPE))
                .contentType("application/json-patch+json")
                .content(
                    entityList(
                        "v3",
                        DATASET_URN,
                        RETIRED_ASPECT,
                        "{\"value\":{\"patch\":[{\"op\":\"add\",\"path\":\"/title\",\"value\":\"t\"}]}}"))));

    verify(mockEntityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
  }

  /**
   * A write that adds a reference to a retired entity type gets past the urn validation of the
   * request to the entity service, whose pre-commit validator rejects it: a 400 naming the urn.
   */
  @Test(dataProvider = "versionsAndModes")
  public void testWriteAddingReferenceToRetiredTypeIsRejected(
      String version, UnknownDataHandlingModes.Mode mode) throws Exception {
    mode.use();
    ValidationException rejection = preCommitRejection();
    when(mockEntityService.ingestProposal(any(), any(AspectsBatch.class), anyBoolean()))
        .thenThrow(rejection);

    mockMvc
        .perform(
            MockMvcRequestBuilders.post(
                    aspectPath(version, RETIRED_ASPECT_ENTITY_TYPE, DATASET_URN, "ownership"))
                .param("async", "false")
                .contentType(MediaType.APPLICATION_JSON)
                .content(aspectBody(version, OWNERSHIP_VALUE)))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.message", containsString(RETIRED_ENTITY_URN)));
    verify(mockEntityService).ingestProposal(any(), any(AspectsBatch.class), eq(false));
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testTimeseriesReadOfRetiredAspectIsABadRequest(UnknownDataHandlingModes.Mode mode)
      throws Exception {
    mode.use();

    mockMvc
        .perform(
            MockMvcRequestBuilders.get(
                    "/openapi/v2/timeseries/" + RETIRED_ASPECT_ENTITY_TYPE + "/" + RETIRED_ASPECT)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isBadRequest());

    verifyNoInteractions(mockTimeseriesAspectService);
  }

  @Test(dataProvider = "versionsAndModes")
  public void testDeleteOfRetiredNameIsRejected(String version, UnknownDataHandlingModes.Mode mode)
      throws Exception {
    mode.use();

    for (MockHttpServletRequestBuilder delete :
        List.of(
            MockMvcRequestBuilders.delete(
                entityPath(version, RETIRED_ENTITY_TYPE, RETIRED_ENTITY_URN)),
            MockMvcRequestBuilders.delete(
                    entityPath(version, RETIRED_ASPECT_ENTITY_TYPE, DATASET_URN))
                .param("aspects", RETIRED_ASPECT),
            MockMvcRequestBuilders.delete(
                aspectPath(version, RETIRED_ASPECT_ENTITY_TYPE, DATASET_URN, RETIRED_ASPECT)),
            MockMvcRequestBuilders.delete(
                aspectPath(version, RETIRED_ENTITY_TYPE, RETIRED_ENTITY_URN, "status")))) {
      mockMvc
          .perform(delete)
          .andExpect(status().isBadRequest())
          .andExpect(
              jsonPath("$.message")
                  .value(
                      containsString(
                          "SYSTEM_UPDATE_DELETE_RETIRED_ENTITIES_IMMEDIATE_DELETE_TOMBSTONES")));
    }

    verifyNoInteractions(mockEntityService, mockTimeseriesAspectService);
  }

  @Test(dataProvider = "versionsAndModes")
  public void testStillRegisteredNamesKeepWorking(
      String version, UnknownDataHandlingModes.Mode mode) throws Exception {
    mode.use();

    // A delete that also names a retired aspect is rejected whole: nothing is deleted.
    mockMvc
        .perform(
            MockMvcRequestBuilders.delete(
                    entityPath(version, RETIRED_ASPECT_ENTITY_TYPE, DATASET_URN))
                .param("aspects", RETIRED_ASPECT, "status"))
        .andExpect(status().isBadRequest());
    verifyNoInteractions(mockEntityService);

    // The registered aspect alone still deletes.
    mockMvc
        .perform(
            MockMvcRequestBuilders.delete(
                    entityPath(version, RETIRED_ASPECT_ENTITY_TYPE, DATASET_URN))
                .param("aspects", "status"))
        .andExpect(status().is2xxSuccessful());
    verify(mockEntityService)
        .deleteAspect(any(), eq(DATASET_URN), eq("status"), anyMap(), anyBoolean());
    verify(mockEntityService, never()).deleteUrn(any(), any(Urn.class));

    // The aspect retired from datasets is still registered on charts.
    mockMvc
        .perform(
            MockMvcRequestBuilders.post(aspectPath(version, "chart", CHART_URN, RETIRED_ASPECT))
                .contentType(MediaType.APPLICATION_JSON)
                .content(aspectBody(version, CHART_INFO_VALUE)))
        .andExpect(status().is2xxSuccessful());
    verify(mockEntityService).ingestProposal(any(), any(AspectsBatch.class), eq(false));
  }

  @Test(dataProvider = "versionsAndModes")
  public void testClearNamingOnlyRetiredAspectsStillClears(
      String version, UnknownDataHandlingModes.Mode mode) throws Exception {
    mode.use();

    mockMvc
        .perform(
            MockMvcRequestBuilders.delete(
                    entityPath(version, RETIRED_ASPECT_ENTITY_TYPE, DATASET_URN))
                .param("aspects", RETIRED_ASPECT)
                .param("clear", "true"))
        .andExpect(status().is2xxSuccessful());

    // Every registered aspect but the key, as without a retired aspect named.
    verify(mockEntityService)
        .deleteAspect(any(), eq(DATASET_URN), eq("status"), anyMap(), anyBoolean());
    verify(mockEntityService, never())
        .deleteAspect(any(), anyString(), eq(RETIRED_ASPECT), anyMap(), anyBoolean());
    verify(mockEntityService, never()).deleteUrn(any(), any(Urn.class));
  }

  /** How ingest fails when the pre-commit validator rejects the dataset ownership written. */
  private ValidationException preCommitRejection() {
    ChangeMCP item = mock(ChangeMCP.class);
    when(item.getUrn()).thenReturn(UrnUtils.getUrn(DATASET_URN));
    when(item.getAspectName()).thenReturn("ownership");
    when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(item.getRecordTemplate())
        .thenReturn(
            new Ownership()
                .setOwners(
                    new OwnerArray(
                        List.of(
                            new Owner()
                                .setOwner(UrnUtils.getUrn(RETIRED_ENTITY_URN))
                                .setType(OwnershipType.DATAOWNER)))));
    RetrieverContext retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getAspectRetriever()).thenReturn(testAspectRetriever);
    ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    new RetiredEntityReferenceValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(RetiredEntityReferenceValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of("UPSERT"))
                .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                .build())
        .validatePreCommit(OperationFingerprint.EMPTY, List.of(item), retrieverContext)
        .forEach(exceptions::addException);
    assertTrue(exceptions.hasFatalExceptions());
    return new ValidationException(exceptions);
  }

  private static ResultActions expectRetiredNotFound(ResultActions result) throws Exception {
    return result
        .andExpect(status().isNotFound())
        .andExpect(
            header()
                .string(
                    GenericEntitiesController.NOT_FOUND_HEADER,
                    GlobalControllerExceptionHandler.RETIRED_NOT_FOUND_REASON));
  }

  private static void expectRejectedAsRetired(ResultActions result) throws Exception {
    result
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.message", containsString("retired")));
  }

  private static String entitiesPath(String version, String entityType) {
    return String.format("/openapi/%s/entity/%s", version, entityType);
  }

  private static String entityPath(String version, String entityType, String urn) {
    return String.format("/openapi/%s/entity/%s/%s", version, entityType, urn);
  }

  private static String aspectPath(
      String version, String entityType, String urn, String aspectName) {
    return String.format("/openapi/%s/entity/%s/%s/%s", version, entityType, urn, aspectName);
  }

  /** An aspect value, in the request body format of the API version. */
  private static String aspectBody(String version, String valueJson) {
    return "v2".equals(version) ? valueJson : "{\"value\":" + valueJson + "}";
  }

  /** One entity with one aspect, in the request body format of the API version. */
  private static String entityList(
      String version, String urn, String aspectName, String aspectJson) {
    String aspects = String.format("\"%s\":%s", aspectName, aspectJson);
    return "v2".equals(version)
        ? String.format("[{\"urn\":\"%s\",\"aspects\":{%s}}]", urn, aspects)
        : String.format("[{\"urn\":\"%s\",%s}]", urn, aspects);
  }

  @TestConfiguration
  public static class RetiredNameControllerTestConfig {

    @Bean
    public ObjectMapper objectMapper() {
      return new ObjectMapper();
    }

    @Bean("testAspectRetriever")
    public AspectRetriever testAspectRetriever() {
      EntityRegistry registry = spy(TestOperationContexts.constructNewEntityRegistry());
      doReturn(RetiredNamesForTests.TOMBSTONE).when(registry).getRetiredNames();
      AspectRetriever aspectRetriever = mock(AspectRetriever.class);
      when(aspectRetriever.getEntityRegistry()).thenReturn(registry);
      return aspectRetriever;
    }

    @Bean(name = "systemOperationContext")
    public OperationContext systemOperationContext(
        @Qualifier("testAspectRetriever") AspectRetriever aspectRetriever) {
      return TestOperationContexts.systemContextNoSearchAuthorization(aspectRetriever);
    }

    @Bean("entityRegistry")
    @Primary
    public EntityRegistry entityRegistry(
        @Qualifier("systemOperationContext") final OperationContext testOperationContext) {
      return testOperationContext.getEntityRegistry();
    }

    @Bean("graphService")
    @Primary
    public ElasticSearchGraphService graphService() {
      return mock(ElasticSearchGraphService.class);
    }

    @Bean
    public AuthorizerChain authorizerChain() {
      return mock(AuthorizerChain.class);
    }
  }
}
