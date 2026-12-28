package io.datahubproject.openapi.v3.controller;

import static com.linkedin.metadata.Constants.ASSERTION_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.ASSERTION_RUN_EVENT_ASPECT_NAME;
import static com.linkedin.metadata.Constants.CORP_USER_CREDENTIALS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.CORP_USER_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATASET_PROFILE_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DOCUMENT_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.INVITE_TOKEN_ENTITY_NAME;
import static com.linkedin.metadata.Constants.QUERY_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.QUERY_SUBJECTS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SECRETS_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SUB_TYPES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.TAG_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VIEW_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.utils.GenericRecordUtils.JSON;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static org.testng.Assert.*;
import static org.testng.AssertJUnit.assertEquals;
import static org.testng.AssertJUnit.assertNull;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.authorization.AuthorizerChain;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.assertion.AssertionInfo;
import com.linkedin.assertion.AssertionRunEvent;
import com.linkedin.assertion.AssertionRunStatus;
import com.linkedin.assertion.AssertionType;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipSource;
import com.linkedin.common.OwnershipSourceType;
import com.linkedin.common.Status;
import com.linkedin.common.SubTypes;
import com.linkedin.common.TagAssociation;
import com.linkedin.common.TagAssociationArray;
import com.linkedin.common.urn.TagUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.LongMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringMap;
import com.linkedin.datahub.graphql.featureflags.FeatureFlags;
import com.linkedin.dataset.DatasetProfile;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.gms.factory.entity.versioning.EntityVersioningServiceFactory;
import com.linkedin.identity.CorpUserCredentials;
import com.linkedin.identity.CorpUserInfo;
import com.linkedin.knowledge.DocumentInfo;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.authorization.EntityAuthorizationUtils;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.entity.EntityServiceImpl;
import com.linkedin.metadata.entity.HardDeleteService;
import com.linkedin.metadata.entity.IngestResult;
import com.linkedin.metadata.entity.UpdateAspectResult;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.entity.versioning.BatchResolveItem;
import com.linkedin.metadata.entity.versioning.BatchResolveResult;
import com.linkedin.metadata.entity.versioning.CurrentVersionsPage;
import com.linkedin.metadata.entity.versioning.EntityVersioningService;
import com.linkedin.metadata.entity.versioning.ResolvedVersion;
import com.linkedin.metadata.entity.versioning.VersionSetCascadeDeleter;
import com.linkedin.metadata.entity.versioning.VersionSetDeleteResult;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.AggregationMetadata;
import com.linkedin.metadata.search.AggregationMetadataArray;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResultMetadata;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.metadata.service.DocumentAuthorizationUtils;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.SearchUtil;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.query.QueryLanguage;
import com.linkedin.query.QueryProperties;
import com.linkedin.query.QuerySource;
import com.linkedin.query.QueryStatement;
import com.linkedin.query.QuerySubject;
import com.linkedin.query.QuerySubjectArray;
import com.linkedin.query.QuerySubjects;
import com.linkedin.util.Pair;
import com.linkedin.versionset.VersionSetProperties;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.datahubproject.metadata.context.ValidationContext;
import io.datahubproject.openapi.config.GlobalControllerExceptionHandler;
import io.datahubproject.openapi.config.SpringWebConfig;
import io.datahubproject.openapi.config.TracingInterceptor;
import io.datahubproject.openapi.exception.InvalidUrnException;
import io.datahubproject.openapi.test.AuthorizerChainTestSupport;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.http.HttpStatus;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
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
import org.springframework.test.util.AopTestUtils;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.result.MockMvcResultMatchers;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@SpringBootTest(classes = {SpringWebConfig.class})
@ComponentScan(basePackages = {"io.datahubproject.openapi.v3.controller.EntityController"})
@Import({
  SpringWebConfig.class,
  TracingInterceptor.class,
  EntityController.class,
  EntityControllerTest.EntityControllerTestConfig.class,
  EntityVersioningServiceFactory.class,
  GlobalControllerExceptionHandler.class, // ensure error responses
})
@AutoConfigureWebMvc
@AutoConfigureMockMvc
public class EntityControllerTest extends AbstractTestNGSpringContextTests {

  private static final String TEST_QUERY_STATEMENT = "SELECT sensitive FROM restricted_table";
  private static final String TEST_VIEW_LOGIC = "SELECT sensitive FROM restricted_view_table";

  @Autowired private EntityController entityController;
  @Autowired private MockMvc mockMvc;
  @Autowired private AuthorizerChain authorizerChain;
  @Autowired private EntityRegistry entityRegistry;
  @Autowired private OperationContext opContext;

  @Autowired
  @Qualifier("testAspectRetriever")
  private AspectRetriever testAspectRetriever;

  @MockitoBean private ConfigurationProvider configurationProvider;
  @MockitoBean private EntityServiceImpl mockEntityService;
  @MockitoBean private SearchService mockSearchService;
  @MockitoBean private TimeseriesAspectService mockTimeseriesAspectService;
  @MockitoBean private SystemTelemetryContext systemTelemetryContext;

  @MockitoBean private VersionSetCascadeDeleter versionSetCascadeDeleter;

  @MockitoBean(name = "versionSnapshotRules")
  private VersionSnapshotRules versionSnapshotRules;

  @Captor private ArgumentCaptor<AspectsBatch> batchCaptor;

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @BeforeMethod
  public void setup() {
    org.mockito.MockitoAnnotations.openMocks(this);
    reset(
        mockEntityService,
        mockSearchService,
        mockTimeseriesAspectService,
        testAspectRetriever,
        authorizerChain);
    AuthorizerChainTestSupport.stubAllowViaOneArgOnly(authorizerChain);
    when(testAspectRetriever.getEntityRegistry()).thenReturn(entityRegistry);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  public void initTest() {
    assertNotNull(entityController);
  }

  @Test
  public void testSearchOrderPreserved() throws Exception {
    List<Urn> TEST_URNS =
        List.of(
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)"),
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,2,PROD)"),
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,3,PROD)"));

    // Mock scroll ascending/descending results
    ScrollResult expectedResultAscending =
        new ScrollResult()
            .setNumEntities(3)
            .setEntities(
                new SearchEntityArray(
                    List.of(
                        new SearchEntity()
                            .setEntity(TEST_URNS.get(0))
                            .setExtraFields(
                                new StringMap(Collections.singletonMap("scrollId", "test-id-0"))),
                        new SearchEntity()
                            .setEntity(TEST_URNS.get(1))
                            .setExtraFields(
                                new StringMap(Collections.singletonMap("scrollId", "test-id-1"))),
                        new SearchEntity()
                            .setEntity(TEST_URNS.get(2))
                            .setExtraFields(
                                new StringMap(
                                    Collections.singletonMap("scrollId", "test-id-2"))))));
    when(mockSearchService.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataset")),
            anyString(),
            nullable(Filter.class),
            eq(Collections.singletonList(SearchUtil.sortBy("urn", SortOrder.valueOf("ASCENDING")))),
            nullable(String.class),
            nullable(String.class),
            anyInt()))
        .thenReturn(expectedResultAscending);
    ScrollResult expectedResultDescending =
        new ScrollResult()
            .setNumEntities(3)
            .setEntities(
                new SearchEntityArray(
                    List.of(
                        new SearchEntity()
                            .setEntity(TEST_URNS.get(2))
                            .setExtraFields(
                                new StringMap(Collections.singletonMap("scrollId", "test-id-2"))),
                        new SearchEntity()
                            .setEntity(TEST_URNS.get(1))
                            .setExtraFields(
                                new StringMap(Collections.singletonMap("scrollId", "test-id-1"))),
                        new SearchEntity()
                            .setEntity(TEST_URNS.get(0))
                            .setExtraFields(
                                new StringMap(
                                    Collections.singletonMap("scrollId", "test-id-0"))))));
    when(mockSearchService.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataset")),
            anyString(),
            nullable(Filter.class),
            eq(
                Collections.singletonList(
                    SearchUtil.sortBy("urn", SortOrder.valueOf("DESCENDING")))),
            nullable(String.class),
            nullable(String.class),
            anyInt()))
        .thenReturn(expectedResultDescending);
    // Mock entity aspect
    when(mockEntityService.getEnvelopedVersionedAspects(
            any(OperationContext.class), anyMap(), eq(false)))
        .thenReturn(
            Map.of(
                TEST_URNS.get(0),
                    List.of(
                        new EnvelopedAspect()
                            .setName("status")
                            .setValue(new Aspect(new Status().data()))),
                TEST_URNS.get(1),
                    List.of(
                        new EnvelopedAspect()
                            .setName("status")
                            .setValue(new Aspect(new Status().data()))),
                TEST_URNS.get(2),
                    List.of(
                        new EnvelopedAspect()
                            .setName("status")
                            .setValue(new Aspect(new Status().data())))));

    // test ASCENDING
    mockMvc
        .perform(
            MockMvcRequestBuilders.get("/openapi/v3/entity/dataset")
                .param("sortOrder", "ASCENDING")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful())
        .andExpect(
            MockMvcResultMatchers.jsonPath("$.entities[0].urn").value(TEST_URNS.get(0).toString()))
        .andExpect(
            MockMvcResultMatchers.jsonPath("$.entities[1].urn").value(TEST_URNS.get(1).toString()))
        .andExpect(
            MockMvcResultMatchers.jsonPath("$.entities[2].urn").value(TEST_URNS.get(2).toString()));

    // test DESCENDING
    mockMvc
        .perform(
            MockMvcRequestBuilders.get("/openapi/v3/entity/dataset")
                .accept(MediaType.APPLICATION_JSON)
                .param("sortOrder", "DESCENDING"))
        .andExpect(status().is2xxSuccessful())
        .andExpect(
            MockMvcResultMatchers.jsonPath("$.entities[0].urn").value(TEST_URNS.get(2).toString()))
        .andExpect(
            MockMvcResultMatchers.jsonPath("$.entities[1].urn").value(TEST_URNS.get(1).toString()))
        .andExpect(
            MockMvcResultMatchers.jsonPath("$.entities[2].urn").value(TEST_URNS.get(0).toString()));
  }

  @Test
  public void testDeleteEntity() throws Exception {
    reset(authorizerChain);
    AuthorizerChainTestSupport.stubAllowViaOperationContextAuthorizer(authorizerChain);

    Urn TEST_URN = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,4,PROD)");

    // test delete entity
    mockMvc
        .perform(
            MockMvcRequestBuilders.delete(String.format("/openapi/v3/entity/dataset/%s", TEST_URN))
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful());

    // test delete entity by aspect key
    mockMvc
        .perform(
            MockMvcRequestBuilders.delete(String.format("/openapi/v3/entity/dataset/%s", TEST_URN))
                .param("aspects", "datasetKey")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful());

    verify(mockEntityService, times(2)).deleteUrn(any(), eq(TEST_URN));

    // test delete entity by non-key aspect
    reset(mockEntityService);
    mockMvc
        .perform(
            MockMvcRequestBuilders.delete(String.format("/openapi/v3/entity/dataset/%s", TEST_URN))
                .param("aspects", "status")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful());
    verify(mockEntityService, times(1))
        .deleteAspect(any(), eq(TEST_URN.toString()), eq("status"), anyMap(), eq(true));

    // test delete entity clear
    reset(mockEntityService);
    mockMvc
        .perform(
            MockMvcRequestBuilders.delete(String.format("/openapi/v3/entity/dataset/%s", TEST_URN))
                .param("clear", "true")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful());

    entityRegistry.getEntitySpec(DATASET_ENTITY_NAME).getAspectSpecs().stream()
        .map(AspectSpec::getName)
        .filter(aspectName -> !"datasetKey".equals(aspectName))
        .forEach(
            aspectName ->
                verify(mockEntityService)
                    .deleteAspect(
                        any(), eq(TEST_URN.toString()), eq(aspectName), anyMap(), eq(true)));
  }

  /** A whole-entity delete goes through the hard delete service, with the same response. */
  @Test
  public void testDeleteEntityDelegatesToTheHardDeleteService() throws Exception {
    reset(authorizerChain, mockEntityService);
    AuthorizerChainTestSupport.stubAllowViaOperationContextAuthorizer(authorizerChain);
    Urn TEST_URN = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,5,PROD)");
    HardDeleteService hardDeleteService = mock(HardDeleteService.class);
    // The context is shared by every test here, so the controller gets its own field back.
    Object controller = AopTestUtils.getUltimateTargetObject(entityController);
    Object previous = ReflectionTestUtils.getField(controller, "hardDeleteService");
    ReflectionTestUtils.setField(controller, "hardDeleteService", hardDeleteService);
    try {
      mockMvc
          .perform(
              MockMvcRequestBuilders.delete(
                      String.format("/openapi/v3/entity/dataset/%s", TEST_URN))
                  .accept(MediaType.APPLICATION_JSON))
          .andExpect(status().is2xxSuccessful());
    } finally {
      ReflectionTestUtils.setField(controller, "hardDeleteService", previous);
    }

    verify(hardDeleteService).deleteEntity(any(), eq(TEST_URN));
    verify(mockEntityService, never()).deleteUrn(any(), any(Urn.class));
  }

  @Test
  public void testAlternativeMCPValidation() throws InvalidUrnException, JsonProcessingException {
    final AspectSpec aspectSpec =
        entityRegistry
            .getEntitySpec(STRUCTURED_PROPERTY_ENTITY_NAME)
            .getAspectSpec(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME);

    // Enable Alternative MCP Validation via mock
    OperationContext opContextSpy = spy(opContext);
    ValidationContext mockValidationContext = mock(ValidationContext.class);
    when(mockValidationContext.isAlternateValidation()).thenReturn(true);
    when(opContextSpy.getValidationContext()).thenReturn(mockValidationContext);

    final String testBody =
        "[\n"
            + "    {\n"
            + "      \"urn\": \"urn:li:structuredProperty:io.acryl.privacy.retentionTime05\",\n"
            + "      \"propertyDefinition\": {\n"
            + "        \"value\": {\n"
            + "          \"allowedValues\": [\n"
            + "            {\n"
            + "              \"value\": {\n"
            + "                \"string\": \"foo2\"\n"
            + "              },\n"
            + "              \"description\": \"test foo2 value\"\n"
            + "            },\n"
            + "            {\n"
            + "              \"value\": {\n"
            + "                \"string\": \"bar2\"\n"
            + "              },\n"
            + "              \"description\": \"test bar2 value\"\n"
            + "            }\n"
            + "          ],\n"
            + "          \"entityTypes\": [\n"
            + "            \"urn:li:entityType:datahub.dataset\"\n"
            + "          ],\n"
            + "          \"qualifiedName\": \"io.acryl.privacy.retentionTime05\",\n"
            + "          \"displayName\": \"Retention Time 03\",\n"
            + "          \"cardinality\": \"SINGLE\",\n"
            + "          \"valueType\": \"urn:li:dataType:datahub.string\"\n"
            + "        }\n"
            + "      }\n"
            + "    }\n"
            + "]";

    AspectsBatch testAspectsBatch =
        entityController.toMCPBatch(
            opContextSpy,
            testBody,
            opContext.getSessionActorContext().getAuthentication().getActor());

    GenericAspect aspect =
        testAspectsBatch.getMCPItems().get(0).getMetadataChangeProposal().getAspect();
    RecordTemplate propertyDefinition =
        GenericRecordUtils.deserializeAspect(aspect.getValue(), JSON, aspectSpec);
    assertEquals(
        propertyDefinition.data().get("entityTypes"), List.of("urn:li:entityType:datahub.dataset"));

    // test alternative
    reset(mockValidationContext);
    when(mockValidationContext.isAlternateValidation()).thenReturn(false);
    testAspectsBatch =
        entityController.toMCPBatch(
            opContextSpy,
            testBody,
            opContext.getSessionActorContext().getAuthentication().getActor());

    aspect = testAspectsBatch.getMCPItems().get(0).getMetadataChangeProposal().getAspect();
    propertyDefinition = GenericRecordUtils.deserializeAspect(aspect.getValue(), JSON, aspectSpec);
    assertEquals(
        propertyDefinition.data().get("entityTypes"), List.of("urn:li:entityType:datahub.dataset"));
  }

  @Test
  public void testTimeseriesAspect() throws Exception {
    Urn TEST_URN = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)");
    DatasetProfile firstDatasetProfile =
        new DatasetProfile()
            .setRowCount(1)
            .setColumnCount(10)
            .setMessageId("testOld")
            .setTimestampMillis(100);
    DatasetProfile secondDatasetProfile =
        new DatasetProfile()
            .setRowCount(10)
            .setColumnCount(100)
            .setMessageId("testLatest")
            .setTimestampMillis(200);

    // Mock expected timeseries service response
    when(mockTimeseriesAspectService.getLatestTimeseriesAspectValues(
            any(OperationContext.class),
            eq(Set.of(TEST_URN)),
            eq(Set.of(DATASET_PROFILE_ASPECT_NAME)),
            eq(Map.of(DATASET_PROFILE_ASPECT_NAME, 150L))))
        .thenReturn(
            Map.of(
                TEST_URN,
                Map.of(
                    DATASET_PROFILE_ASPECT_NAME,
                    new com.linkedin.metadata.aspect.EnvelopedAspect()
                        .setAspect(GenericRecordUtils.serializeAspect(firstDatasetProfile)))));

    when(mockTimeseriesAspectService.getLatestTimeseriesAspectValues(
            any(OperationContext.class),
            eq(Set.of(TEST_URN)),
            eq(Set.of(DATASET_PROFILE_ASPECT_NAME)),
            eq(Map.of())))
        .thenReturn(
            Map.of(
                TEST_URN,
                Map.of(
                    DATASET_PROFILE_ASPECT_NAME,
                    new com.linkedin.metadata.aspect.EnvelopedAspect()
                        .setAspect(GenericRecordUtils.serializeAspect(secondDatasetProfile)))));

    // test timeseries latest aspect
    mockMvc
        .perform(
            MockMvcRequestBuilders.get("/openapi/v3/entity/dataset/{urn}/datasetprofile", TEST_URN)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful())
        .andExpect(MockMvcResultMatchers.jsonPath("$.value.rowCount").value(10))
        .andExpect(MockMvcResultMatchers.jsonPath("$.value.columnCount").value(100))
        .andExpect(MockMvcResultMatchers.jsonPath("$.value.messageId").value("testLatest"));

    // test oldd aspect
    mockMvc
        .perform(
            MockMvcRequestBuilders.get("/openapi/v3/entity/dataset/{urn}/datasetprofile", TEST_URN)
                .param("version", "150")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful())
        .andExpect(MockMvcResultMatchers.jsonPath("$.value.rowCount").value(1))
        .andExpect(MockMvcResultMatchers.jsonPath("$.value.columnCount").value(10))
        .andExpect(MockMvcResultMatchers.jsonPath("$.value.messageId").value("testOld"));
  }

  @TestConfiguration
  public static class EntityControllerTestConfig {

    @Bean
    public ObjectMapper objectMapper() {
      return new ObjectMapper();
    }

    @Bean("testAspectRetriever")
    public AspectRetriever testAspectRetriever() {
      AspectRetriever aspectRetriever = mock(AspectRetriever.class);
      when(aspectRetriever.getEntityRegistry())
          .thenReturn(TestOperationContexts.defaultEntityRegistry());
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
      AuthorizerChain authorizerChain = mock(AuthorizerChain.class);

      Authentication authentication = mock(Authentication.class);
      when(authentication.getActor()).thenReturn(new Actor(ActorType.USER, "datahub"));
      AuthorizerChainTestSupport.stubAllowViaOneArgOnly(authorizerChain);
      AuthenticationContext.setAuthentication(authentication);

      return authorizerChain;
    }
  }

  private void denyManageUserCredentialsOnly() {
    when(authorizerChain.authorize(any(AuthorizationRequest.class)))
        .thenAnswer(
            invocation -> {
              AuthorizationRequest request = invocation.getArgument(0);
              AuthorizationResult.Type type =
                  PoliciesConfig.MANAGE_USER_CREDENTIALS_PRIVILEGE
                          .getType()
                          .equals(request.getPrivilege())
                      ? AuthorizationResult.Type.DENY
                      : AuthorizationResult.Type.ALLOW;
              return new AuthorizationResult(request, type, "");
            });
  }

  private void stubCorpUserAspects(Urn userUrn) {
    when(mockEntityService.getEnvelopedVersionedAspects(
            any(OperationContext.class), anyMap(), eq(false)))
        .thenReturn(
            Map.of(
                userUrn,
                List.of(
                    new EnvelopedAspect()
                        .setName(CORP_USER_INFO_ASPECT_NAME)
                        .setValue(new Aspect(new CorpUserInfo().setActive(true).data())),
                    new EnvelopedAspect()
                        .setName(CORP_USER_CREDENTIALS_ASPECT_NAME)
                        .setValue(
                            new Aspect(
                                new CorpUserCredentials()
                                    .setSalt("salt")
                                    .setHashedPassword("hash")
                                    .data())))));
  }

  @Test
  public void testCredentialsAspectDeniedWithoutManageUserCredentials() throws Exception {
    Urn userUrn = UrnUtils.getUrn("urn:li:corpuser:victim");
    denyManageUserCredentialsOnly();
    stubCorpUserAspects(userUrn);

    mockMvc
        .perform(
            MockMvcRequestBuilders.get(
                    "/openapi/v3/entity/corpuser/{urn}/corpUserCredentials", userUrn)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isForbidden());
    // Case-insensitive path segments must not bypass the gate.
    mockMvc
        .perform(
            MockMvcRequestBuilders.get(
                    "/openapi/v3/entity/corpuser/{urn}/corpusercredentials", userUrn)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isForbidden());
    // HEAD shares the gate: existence of credential material is not disclosed either.
    mockMvc
        .perform(
            MockMvcRequestBuilders.head(
                "/openapi/v3/entity/corpuser/{urn}/corpUserCredentials", userUrn))
        .andExpect(status().isForbidden());
    verify(mockEntityService, never())
        .getEnvelopedVersionedAspects(any(OperationContext.class), anyMap(), anyBoolean());
  }

  @Test
  public void testCredentialsAspectOmittedFromEntityWithoutManageUserCredentials()
      throws Exception {
    Urn userUrn = UrnUtils.getUrn("urn:li:corpuser:victim");
    denyManageUserCredentialsOnly();
    stubCorpUserAspects(userUrn);

    mockMvc
        .perform(
            MockMvcRequestBuilders.get("/openapi/v3/entity/corpuser/{urn}", userUrn)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful())
        .andExpect(MockMvcResultMatchers.jsonPath("$.urn").value(userUrn.toString()))
        .andExpect(MockMvcResultMatchers.jsonPath("$.corpUserInfo.value.active").value(true))
        .andExpect(MockMvcResultMatchers.jsonPath("$.corpUserCredentials").doesNotExist());
  }

  @Test
  public void testCredentialsAspectReturnedWithManageUserCredentials() throws Exception {
    Urn userUrn = UrnUtils.getUrn("urn:li:corpuser:victim");
    stubCorpUserAspects(userUrn);

    mockMvc
        .perform(
            MockMvcRequestBuilders.get(
                    "/openapi/v3/entity/corpuser/{urn}/corpUserCredentials", userUrn)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful())
        .andExpect(MockMvcResultMatchers.jsonPath("$.value.hashedPassword").value("hash"));
  }

  @Test
  public void testGetEntityBatchWithMultipleEntities() throws Exception {
    List<Urn> TEST_URNS =
        List.of(
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)"),
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,2,PROD)"));

    // Mock entity aspect response
    when(mockEntityService.getEnvelopedVersionedAspects(
            any(OperationContext.class), anyMap(), eq(false)))
        .thenReturn(
            Map.of(
                TEST_URNS.get(0),
                List.of(
                    new EnvelopedAspect()
                        .setName("status")
                        .setValue(new Aspect(new Status().data()))),
                TEST_URNS.get(1),
                List.of(
                    new EnvelopedAspect()
                        .setName("status")
                        .setValue(new Aspect(new Status().data())))));

    String requestBody =
        String.format(
            "[{\"urn\": \"%s\"}, {\"urn\": \"%s\"}]",
            TEST_URNS.get(0).toString(), TEST_URNS.get(1).toString());

    mockMvc
        .perform(
            MockMvcRequestBuilders.post("/openapi/v3/entity/dataset/batchGet")
                .content(requestBody)
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful())
        .andExpect(MockMvcResultMatchers.jsonPath("$[0].urn").value(TEST_URNS.get(0).toString()))
        .andExpect(MockMvcResultMatchers.jsonPath("$[1].urn").value(TEST_URNS.get(1).toString()));
  }

  @DataProvider
  public Object[][] bridgeDocumentAuthorizationCases() {
    return new Object[][] {{true, false, true}, {false, true, true}, {false, false, false}};
  }

  @Test(dataProvider = "bridgeDocumentAuthorizationCases")
  public void testGetBridgeDocumentAuthorization(
      boolean canViewDocument, boolean canViewSource, boolean expectedAllowed) throws Exception {
    Urn documentUrn = UrnUtils.getUrn("urn:li:document:bridge-dataset-api-test");
    Urn sourceUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,bridge-source,PROD)");
    when(testAspectRetriever.getLatestAspectObjects(
            any(),
            eq(Set.of(documentUrn)),
            eq(Set.of(DOCUMENT_INFO_ASPECT_NAME, SUB_TYPES_ASPECT_NAME))))
        .thenReturn(Map.of(documentUrn, bridgeDocumentAspects(sourceUrn)));
    stubViewAuthorization(documentUrn, sourceUrn, canViewDocument, canViewSource);
    when(mockEntityService.getEnvelopedVersionedAspects(
            any(OperationContext.class), anyMap(), eq(false)))
        .thenReturn(
            Map.of(
                documentUrn,
                List.of(
                    new EnvelopedAspect()
                        .setName("status")
                        .setValue(new Aspect(new Status().data())))));

    try (MockedStatic<AuthUtil> authUtil =
        org.mockito.Mockito.mockStatic(AuthUtil.class, org.mockito.Mockito.CALLS_REAL_METHODS)) {
      authUtil.when(AuthUtil::isRestApiAuthorizationEnabled).thenReturn(true);
      org.springframework.test.web.servlet.ResultActions result =
          mockMvc.perform(
              MockMvcRequestBuilders.post("/openapi/v3/entity/document/batchGet")
                  .content(String.format("[{\"urn\": \"%s\"}]", documentUrn))
                  .contentType(MediaType.APPLICATION_JSON)
                  .accept(MediaType.APPLICATION_JSON));

      if (expectedAllowed) {
        result
            .andExpect(status().is2xxSuccessful())
            .andExpect(MockMvcResultMatchers.jsonPath("$[0].urn").value(documentUrn.toString()));
      } else {
        result.andExpect(status().isForbidden());
      }
    }
  }

  @DataProvider
  public Object[][] queryViewEntityQueriesCases() {
    return new Object[][] {{true}, {false}};
  }

  /**
   * Reading a query entity's queryProperties aspect (which contains the full SQL statement)
   * requires the {@code VIEW_ENTITY_QUERIES} privilege on the query's subject dataset (query-read
   * authorization is enabled by default).
   */
  @Test(dataProvider = "queryViewEntityQueriesCases")
  public void testGetQueryPropertiesAspectRequiresViewEntityQueries(boolean hasPrivilege)
      throws Exception {
    Urn queryUrn = UrnUtils.getUrn("urn:li:query:view-entity-queries-test");
    Urn subjectDataset =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,query-subject,PROD)");

    when(testAspectRetriever.getLatestAspectObjects(
            any(), eq(Set.of(queryUrn)), eq(Set.of(QUERY_SUBJECTS_ASPECT_NAME))))
        .thenReturn(Map.of(queryUrn, querySubjectAspects(subjectDataset)));
    stubQueryViewAuthorization(hasPrivilege);
    when(mockEntityService.getEnvelopedVersionedAspects(
            any(OperationContext.class), anyMap(), eq(false)))
        .thenReturn(
            Map.of(
                queryUrn,
                List.of(
                    new EnvelopedAspect()
                        .setName(QUERY_PROPERTIES_ASPECT_NAME)
                        .setValue(new Aspect(testQueryProperties().data())))));

    try (MockedStatic<AuthUtil> authUtil =
        Mockito.mockStatic(AuthUtil.class, Mockito.CALLS_REAL_METHODS)) {
      authUtil.when(AuthUtil::isRestApiAuthorizationEnabled).thenReturn(true);
      org.springframework.test.web.servlet.ResultActions result =
          mockMvc.perform(
              MockMvcRequestBuilders.get(
                      String.format("/openapi/v3/entity/query/%s/queryProperties", queryUrn))
                  .accept(MediaType.APPLICATION_JSON));

      if (hasPrivilege) {
        result
            .andExpect(status().is2xxSuccessful())
            .andExpect(
                MockMvcResultMatchers.content()
                    .string(org.hamcrest.Matchers.containsString(TEST_QUERY_STATEMENT)));
      } else {
        result.andExpect(status().isForbidden());
      }
    }
  }

  /**
   * Regression test for the gap Cursor Bugbot flagged on PR #16319: unlike GraphQL's {@code
   * DatasetMapper}, this generic, schema-driven read path had no per-field redaction, so {@code
   * viewProperties} (the dataset's view SQL) was returned unconditionally regardless of {@code
   * VIEW_ENTITY_QUERIES}. Read enforcement happens in {@code
   * EntityController#buildEntityVersionedAspectList} via {@link
   * com.linkedin.metadata.authorization.EntityAuthorizationUtils#isQuerySqlAspectRestricted},
   * withholding the whole aspect (coarser than GraphQL's field-level redaction) since this API has
   * no concept of individual fields within an aspect.
   */
  @Test(dataProvider = "queryViewEntityQueriesCases")
  public void testGetViewPropertiesAspectRequiresViewEntityQueries(boolean hasPrivilege)
      throws Exception {
    Urn datasetUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,view-props-test,PROD)");

    stubQueryViewAuthorization(hasPrivilege);
    when(mockEntityService.getEnvelopedVersionedAspects(
            any(OperationContext.class), anyMap(), eq(false)))
        .thenReturn(
            Map.of(
                datasetUrn,
                List.of(
                    new EnvelopedAspect()
                        .setName(VIEW_PROPERTIES_ASPECT_NAME)
                        .setValue(new Aspect(testViewProperties().data())))));

    try (MockedStatic<AuthUtil> authUtil =
        Mockito.mockStatic(AuthUtil.class, Mockito.CALLS_REAL_METHODS)) {
      authUtil.when(AuthUtil::isRestApiAuthorizationEnabled).thenReturn(true);
      org.springframework.test.web.servlet.ResultActions result =
          mockMvc.perform(
              MockMvcRequestBuilders.get(
                      String.format("/openapi/v3/entity/dataset/%s/viewProperties", datasetUrn))
                  .accept(MediaType.APPLICATION_JSON));

      if (hasPrivilege) {
        result
            .andExpect(status().is2xxSuccessful())
            .andExpect(
                MockMvcResultMatchers.content()
                    .string(org.hamcrest.Matchers.containsString(TEST_VIEW_LOGIC)));
      } else {
        // Whole-aspect redaction (this API has no per-field concept) removes the only aspect
        // requested by this single-aspect endpoint, so the framework's existing "aspect not
        // found" fallback applies — a 404, not the 403 a Query-entity read gets, since here the
        // dataset entity itself is never denied, only this one aspect on it.
        result.andExpect(status().isNotFound());
      }
    }
  }

  /**
   * The query entity collection scroll must not return query entities whose subject datasets do not
   * grant {@code VIEW_ENTITY_QUERIES} to the actor (query-read authorization is enabled by
   * default).
   */
  @Test(dataProvider = "queryViewEntityQueriesCases")
  public void testScrollQueryEntitiesRequiresViewEntityQueries(boolean hasPrivilege)
      throws Exception {
    Urn queryUrn = UrnUtils.getUrn("urn:li:query:view-entity-queries-scroll-test");
    Urn subjectDataset =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:testPlatform,query-scroll-subject,PROD)");

    when(testAspectRetriever.getLatestAspectObjects(
            any(), eq(Set.of(queryUrn)), eq(Set.of(QUERY_SUBJECTS_ASPECT_NAME))))
        .thenReturn(Map.of(queryUrn, querySubjectAspects(subjectDataset)));
    stubQueryViewAuthorization(hasPrivilege);
    when(mockSearchService.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("query")),
            anyString(),
            nullable(Filter.class),
            any(),
            nullable(String.class),
            nullable(String.class),
            anyInt()))
        .thenReturn(
            new ScrollResult()
                .setNumEntities(1)
                .setEntities(
                    new SearchEntityArray(List.of(new SearchEntity().setEntity(queryUrn)))));
    when(mockEntityService.getEnvelopedVersionedAspects(
            any(OperationContext.class), anyMap(), eq(false)))
        .thenReturn(
            Map.of(
                queryUrn,
                List.of(
                    new EnvelopedAspect()
                        .setName(QUERY_PROPERTIES_ASPECT_NAME)
                        .setValue(new Aspect(testQueryProperties().data())))));

    try (MockedStatic<AuthUtil> authUtil =
        Mockito.mockStatic(AuthUtil.class, Mockito.CALLS_REAL_METHODS)) {
      authUtil.when(AuthUtil::isRestApiAuthorizationEnabled).thenReturn(true);
      org.springframework.test.web.servlet.ResultActions result =
          mockMvc.perform(
              MockMvcRequestBuilders.get("/openapi/v3/entity/query")
                  .accept(MediaType.APPLICATION_JSON));

      if (hasPrivilege) {
        result
            .andExpect(status().is2xxSuccessful())
            .andExpect(
                MockMvcResultMatchers.jsonPath("$.entities[0].urn").value(queryUrn.toString()));
      } else {
        // The actor isn't rejected outright — the unauthorized query is filtered out of an
        // otherwise-successful response, the same as GraphQL's listQueries.
        result
            .andExpect(status().is2xxSuccessful())
            .andExpect(MockMvcResultMatchers.jsonPath("$.entities").isEmpty());
      }
    }
  }

  /**
   * A page containing both an authorized and an unauthorized query must keep the authorized one
   * rather than rejecting the whole page — the bug this test guards against would have thrown 403
   * for the entire request merely because one of the two queries was denied.
   *
   * <p>Was flaky under the full module suite (never in isolation): {@code getEntities} first runs a
   * type-level check ({@code EntityAuthorizationUtils.isAPIAuthorizedSearchEntityTypes}) before
   * ever reaching the per-query filtering this test targets, and that check is gated by {@code
   * AuthUtil.isRestApiAuthorizationEnabled} — a {@code private static} field read directly (not
   * through the mockable getter), set by {@code @PostConstruct} on whichever Spring context most
   * recently built an {@code AuthUtil} bean, JVM-wide, independent of this test's own {@code
   * ApplicationContext}. This test's authorizer stub used to recognize only the per-query,
   * dataset-urn-shaped resource spec; whenever an earlier-run test class left that static field
   * {@code true}, the type-level check fired for real (entity type "query", resource spec with a
   * blank entity) and the narrow stub denied it, 403ing before the mixed-page logic ever ran. The
   * stub below now allows the type-level check too, so the outcome no longer depends on that
   * field's value.
   */
  @Test
  public void testScrollQueryEntitiesFiltersMixedPageInsteadOfRejectingIt() throws Exception {
    Urn allowedQueryUrn = UrnUtils.getUrn("urn:li:query:view-entity-queries-scroll-allowed");
    Urn deniedQueryUrn = UrnUtils.getUrn("urn:li:query:view-entity-queries-scroll-denied");
    Urn allowedDataset =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:testPlatform,query-scroll-allowed,PROD)");
    Urn deniedDataset =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:testPlatform,query-scroll-denied,PROD)");

    when(testAspectRetriever.getLatestAspectObjects(
            any(),
            eq(Set.of(allowedQueryUrn, deniedQueryUrn)),
            eq(Set.of(QUERY_SUBJECTS_ASPECT_NAME))))
        .thenReturn(
            Map.of(
                allowedQueryUrn, querySubjectAspects(allowedDataset),
                deniedQueryUrn, querySubjectAspects(deniedDataset)));
    when(mockSearchService.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("query")),
            anyString(),
            nullable(Filter.class),
            any(),
            nullable(String.class),
            nullable(String.class),
            anyInt()))
        .thenReturn(
            new ScrollResult()
                .setNumEntities(2)
                .setEntities(
                    new SearchEntityArray(
                        List.of(
                            new SearchEntity().setEntity(deniedQueryUrn),
                            new SearchEntity().setEntity(allowedQueryUrn)))));
    when(mockEntityService.getEnvelopedVersionedAspects(
            any(OperationContext.class), anyMap(), eq(false)))
        .thenReturn(
            Map.of(
                allowedQueryUrn,
                List.of(
                    new EnvelopedAspect()
                        .setName(QUERY_PROPERTIES_ASPECT_NAME)
                        .setValue(new Aspect(testQueryProperties().data())))));

    try (MockedStatic<AuthUtil> authUtil =
        Mockito.mockStatic(AuthUtil.class, Mockito.CALLS_REAL_METHODS)) {
      authUtil.when(AuthUtil::isRestApiAuthorizationEnabled).thenReturn(true);
      reset(authorizerChain);
      org.mockito.stubbing.Answer<AuthorizationResult> answer =
          invocation -> {
            AuthorizationRequest authRequest = invocation.getArgument(0);
            // Allow both the per-query, dataset-urn-shaped check this test targets AND the
            // type-level check (blank resource entity) that precedes it in getEntities — see the
            // class javadoc above for why the latter must be stubbed too.
            boolean allowed =
                authRequest.getResourceSpec().isPresent()
                    && (authRequest.getResourceSpec().get().getEntity().isEmpty()
                        || allowedDataset
                            .toString()
                            .equals(authRequest.getResourceSpec().get().getEntity()));
            return new AuthorizationResult(
                authRequest,
                allowed ? AuthorizationResult.Type.ALLOW : AuthorizationResult.Type.DENY,
                "mixed-page query scroll test");
          };
      when(authorizerChain.authorize(any(AuthorizationRequest.class))).thenAnswer(answer);
      when(authorizerChain.authorize(
              any(AuthorizationRequest.class), any(Map.class), any(OperationContext.class)))
          .thenAnswer(answer);

      mockMvc
          .perform(
              MockMvcRequestBuilders.get("/openapi/v3/entity/query")
                  .accept(MediaType.APPLICATION_JSON))
          .andExpect(status().is2xxSuccessful())
          .andExpect(MockMvcResultMatchers.jsonPath("$.entities.length()").value(1))
          .andExpect(
              MockMvcResultMatchers.jsonPath("$.entities[0].urn")
                  .value(allowedQueryUrn.toString()));
    }
  }

  /**
   * The type-level search gate reads {@code AuthUtil}'s private flag directly, so a static mock of
   * the getter does not turn it on; the field itself has to be set.
   */
  private static final class RestApiAuthorization implements AutoCloseable {
    private final java.lang.reflect.Field field;
    private final Object previous;

    private RestApiAuthorization(java.lang.reflect.Field field, Object previous) {
      this.field = field;
      this.previous = previous;
    }

    static RestApiAuthorization enable() throws Exception {
      java.lang.reflect.Field field =
          AuthUtil.class.getDeclaredField("isRestApiAuthorizationEnabled");
      field.setAccessible(true);
      RestApiAuthorization restore = new RestApiAuthorization(field, field.get(null));
      field.set(null, true);
      return restore;
    }

    @Override
    public void close() throws Exception {
      field.set(null, previous);
    }
  }

  /** Read privileges of entity types a default non-admin can't read (secrets, invite tokens). */
  private static final Set<String> RESTRICTED_READ_PRIVILEGES =
      Set.of("MANAGE_SECRETS", "MANAGE_USER_CREDENTIALS");

  /** Allows everything except the given privileges, as for a user who lacks them. */
  private void stubAuthorizationDenying(Set<String> deniedPrivileges) {
    reset(authorizerChain);
    org.mockito.stubbing.Answer<AuthorizationResult> answer =
        invocation -> {
          AuthorizationRequest authRequest = invocation.getArgument(0);
          return new AuthorizationResult(
              authRequest,
              deniedPrivileges.contains(authRequest.getPrivilege())
                  ? AuthorizationResult.Type.DENY
                  : AuthorizationResult.Type.ALLOW,
              "restricted entity type scroll test");
        };
    when(authorizerChain.authorize(any(AuthorizationRequest.class))).thenAnswer(answer);
    when(authorizerChain.authorize(
            any(AuthorizationRequest.class), any(Map.class), any(OperationContext.class)))
        .thenAnswer(answer);
  }

  @SuppressWarnings("unchecked")
  private Collection<String> scrollWithoutEntityTypes(Set<String> deniedPrivileges)
      throws Exception {
    Urn datasetUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,untyped-scroll,PROD)");
    when(mockSearchService.scrollAcrossEntities(
            any(OperationContext.class),
            any(),
            anyString(),
            nullable(Filter.class),
            any(),
            nullable(String.class),
            nullable(String.class),
            anyInt()))
        .thenReturn(
            new ScrollResult()
                .setNumEntities(1)
                .setEntities(
                    new SearchEntityArray(List.of(new SearchEntity().setEntity(datasetUrn))))
                .setMetadata(new SearchResultMetadata()));

    try (RestApiAuthorization ignored = RestApiAuthorization.enable()) {
      stubAuthorizationDenying(deniedPrivileges);

      mockMvc
          .perform(
              MockMvcRequestBuilders.post("/openapi/v3/entity/scroll")
                  .content("{}")
                  .contentType(MediaType.APPLICATION_JSON)
                  .accept(MediaType.APPLICATION_JSON))
          .andExpect(status().is2xxSuccessful());
    }

    ArgumentCaptor<Collection<String>> entities = ArgumentCaptor.forClass(Collection.class);
    verify(mockSearchService)
        .scrollAcrossEntities(
            any(OperationContext.class),
            entities.capture(),
            anyString(),
            nullable(Filter.class),
            any(),
            nullable(String.class),
            nullable(String.class),
            anyInt());
    return entities.getValue();
  }

  @Test
  public void testScrollWithoutEntityTypesSkipsTypesTheCallerCannotRead() throws Exception {
    Collection<String> searched = scrollWithoutEntityTypes(RESTRICTED_READ_PRIVILEGES);

    assertTrue(searched.contains(DATASET_ENTITY_NAME));
    assertFalse(searched.contains(SECRETS_ENTITY_NAME));
    assertFalse(searched.contains(INVITE_TOKEN_ENTITY_NAME));
  }

  @Test
  public void testScrollWithoutEntityTypesSearchesEveryTypeForAdmin() throws Exception {
    Collection<String> searched = scrollWithoutEntityTypes(Set.of());

    assertTrue(searched.contains(DATASET_ENTITY_NAME));
    assertTrue(searched.contains(SECRETS_ENTITY_NAME));
    assertTrue(searched.contains(INVITE_TOKEN_ENTITY_NAME));
  }

  @Test
  public void testScrollNamingRestrictedEntityTypeIsDenied() throws Exception {
    try (RestApiAuthorization ignored = RestApiAuthorization.enable()) {
      stubAuthorizationDenying(RESTRICTED_READ_PRIVILEGES);

      mockMvc
          .perform(
              MockMvcRequestBuilders.post("/openapi/v3/entity/scroll")
                  .content(String.format("{\"entities\": [\"%s\"]}", SECRETS_ENTITY_NAME))
                  .contentType(MediaType.APPLICATION_JSON)
                  .accept(MediaType.APPLICATION_JSON))
          .andExpect(status().isForbidden());
    }
    verify(mockSearchService, never())
        .scrollAcrossEntities(
            any(OperationContext.class),
            any(),
            anyString(),
            nullable(Filter.class),
            any(),
            nullable(String.class),
            nullable(String.class),
            anyInt());
  }

  @Test
  public void testGetEntityBatchWithInvalidUrn() throws Exception {
    String requestBody = "[{\"urn\": \"invalid:urn\"}]";

    mockMvc
        .perform(
            MockMvcRequestBuilders.post("/openapi/v3/entity/dataset/batchGet")
                .content(requestBody)
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is4xxClientError())
        .andExpect(
            result -> {
              assertTrue(result.getResolvedException() instanceof InvalidUrnException);
              assertTrue(result.getResolvedException().getMessage().contains("Invalid urn!"));
            });
  }

  @Test
  public void testScrollFilterToRecordTemplate() {
    // Construct expected filter.
    ConjunctiveCriterionArray criteria = new ConjunctiveCriterionArray();
    ConjunctiveCriterion conjunctiveCriterion = new ConjunctiveCriterion();
    Criterion criterion1 =
        new Criterion()
            .setField("name")
            .setValues(new StringArray("foo"))
            .setCondition(Condition.EQUAL);
    Criterion criterion2 =
        new Criterion()
            .setField("anotherName")
            .setValues(new StringArray("bar"))
            .setCondition(Condition.EQUAL);
    conjunctiveCriterion.setAnd(new CriterionArray(criterion1, criterion2));
    criteria.add(conjunctiveCriterion);
    Filter expectedFilter = new Filter().setOr(criteria);

    // Construct tested filter.
    io.datahubproject.openapi.v3.models.ConjunctiveCriterion openapiConjunctiveCriterion =
        io.datahubproject.openapi.v3.models.ConjunctiveCriterion.builder()
            .criteria(
                List.of(
                    io.datahubproject.openapi.v3.models.Criterion.builder()
                        .field("name")
                        .values(List.of("foo"))
                        .build(),
                    io.datahubproject.openapi.v3.models.Criterion.builder()
                        .field("anotherName")
                        .values(List.of("bar"))
                        .build()))
            .build();

    io.datahubproject.openapi.v3.models.Filter openapiFilter =
        io.datahubproject.openapi.v3.models.Filter.builder()
            .and(List.of(openapiConjunctiveCriterion))
            .build();

    // Assert they are equal.
    assertEquals(expectedFilter, openapiFilter.toRecordTemplate());
  }

  @Test
  public void testScrollSortCriteriaToRecordTemplate() {
    // Expected sort criteria.
    SortCriterion sortCriterion = new SortCriterion();
    sortCriterion.setField("name").setOrder(SortOrder.ASCENDING);

    // Tested sort criteria
    io.datahubproject.openapi.v3.models.SortCriterion openapiSortCriterion =
        io.datahubproject.openapi.v3.models.SortCriterion.builder()
            .field("name")
            .order(io.datahubproject.openapi.v3.models.SortCriterion.SortOrder.ASCENDING)
            .build();

    assertEquals(sortCriterion, openapiSortCriterion.toRecordTemplate());
  }

  @Test
  public void testScrollEntitiesWithMultipleSortFields() throws Exception {
    List<Urn> TEST_URNS =
        List.of(
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)"),
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,2,PROD)"));

    ScrollResult expectedResult =
        new ScrollResult()
            .setNumEntities(2)
            .setMetadata(testSearchResultMetadata())
            .setEntities(
                new SearchEntityArray(
                    List.of(
                        new SearchEntity()
                            .setEntity(TEST_URNS.get(0))
                            .setExtraFields(
                                new StringMap(Collections.singletonMap("scrollId", "test-id-1"))),
                        new SearchEntity()
                            .setEntity(TEST_URNS.get(1))
                            .setExtraFields(
                                new StringMap(
                                    Collections.singletonMap("scrollId", "test-id-2"))))));

    when(mockSearchService.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataset")),
            anyString(),
            nullable(Filter.class),
            any(),
            nullable(String.class),
            nullable(String.class),
            anyInt()))
        .thenReturn(expectedResult);

    when(mockEntityService.getEnvelopedVersionedAspects(
            any(OperationContext.class), anyMap(), eq(false)))
        .thenReturn(
            Map.of(
                TEST_URNS.get(0),
                List.of(
                    new EnvelopedAspect()
                        .setName("status")
                        .setValue(new Aspect(new Status().data())))));

    mockMvc
        .perform(
            MockMvcRequestBuilders.post("/openapi/v3/entity/scroll")
                .content("{\"entities\":[\"dataset\"]}")
                .param("sortCriteria", "name", "urn")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful())
        .andExpect(
            MockMvcResultMatchers.jsonPath("$.entities[0].urn").value(TEST_URNS.get(0).toString()));
  }

  @Test
  public void testScrollEntitiesPassesTemplateAndReturnsRouteChain() throws Exception {
    List<Urn> urns =
        List.of(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)"));
    ScrollResult expectedResult =
        new ScrollResult()
            .setNumEntities(1)
            .setMetadata(
                testSearchResultMetadata()
                    .setRouteChain(new StringArray("urn:li:searchTemplate:list")))
            .setEntities(new SearchEntityArray(List.of(new SearchEntity().setEntity(urns.get(0)))));

    ArgumentCaptor<OperationContext> opContextCaptor =
        ArgumentCaptor.forClass(OperationContext.class);
    when(mockSearchService.scrollAcrossEntities(
            opContextCaptor.capture(),
            eq(List.of("dataset")),
            anyString(),
            nullable(Filter.class),
            any(),
            nullable(String.class),
            nullable(String.class),
            anyInt()))
        .thenReturn(expectedResult);
    when(mockEntityService.getEnvelopedVersionedAspects(
            any(OperationContext.class), anyMap(), eq(false)))
        .thenReturn(Map.of());

    mockMvc
        .perform(
            MockMvcRequestBuilders.post("/openapi/v3/entity/scroll")
                .content("{\"entities\":[\"dataset\"]}")
                .param("searchTemplate", "urn:li:searchTemplate:list")
                .param("includeExplain", "true")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful())
        .andExpect(
            MockMvcResultMatchers.jsonPath("$.routeChain[0]").value("urn:li:searchTemplate:list"));

    SearchFlags flags = opContextCaptor.getValue().getSearchContext().getSearchFlags();
    assertEquals(flags.getSearchTemplate().toString(), "urn:li:searchTemplate:list");
    assertTrue(flags.isIncludeExplain());
  }

  @Test
  public void testEntityScrollReturnsTheRouteChainWithoutFacets() throws Exception {
    Urn urn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)");
    ScrollResult expectedResult =
        new ScrollResult()
            .setNumEntities(1)
            .setMetadata(
                testSearchResultMetadata()
                    .setRouteChain(new StringArray("urn:li:searchTemplate:list")))
            .setEntities(new SearchEntityArray(List.of(new SearchEntity().setEntity(urn))));

    when(mockSearchService.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataset")),
            anyString(),
            nullable(Filter.class),
            any(),
            nullable(String.class),
            nullable(String.class),
            anyInt()))
        .thenReturn(expectedResult);
    when(mockEntityService.getEnvelopedVersionedAspects(
            any(OperationContext.class), anyMap(), eq(false)))
        .thenReturn(Map.of());

    mockMvc
        .perform(
            MockMvcRequestBuilders.get("/openapi/v3/entity/dataset")
                .param("includeExplain", "true")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful())
        .andExpect(
            MockMvcResultMatchers.jsonPath("$.routeChain[0]").value("urn:li:searchTemplate:list"))
        .andExpect(MockMvcResultMatchers.jsonPath("$.facets").isEmpty());
  }

  @Test
  public void testScrollEntitiesRejectsANonUrnTemplate() throws Exception {
    mockMvc
        .perform(
            MockMvcRequestBuilders.post("/openapi/v3/entity/scroll")
                .content("{\"entities\":[\"dataset\"]}")
                .param("searchTemplate", "not-a-urn")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isBadRequest());
  }

  @Test
  public void testScrollEntitiesRejectsADatasetTemplate() throws Exception {
    mockMvc
        .perform(
            MockMvcRequestBuilders.post("/openapi/v3/entity/scroll")
                .content("{\"entities\":[\"dataset\"]}")
                .param(
                    "searchTemplate",
                    "urn:li:dataset:(urn:li:dataPlatform:hive,SampleHiveDataset,PROD)")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isBadRequest());
  }

  @Test
  public void testScrollEntitiesRejectsABlankTemplate() throws Exception {
    mockMvc
        .perform(
            MockMvcRequestBuilders.post("/openapi/v3/entity/scroll")
                .content("{\"entities\":[\"dataset\"]}")
                .param("searchTemplate", "")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isBadRequest());
  }

  @Test
  public void testScrollEntitiesAcceptsSearchTemplate() throws Exception {
    List<Urn> urns =
        List.of(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)"));
    ScrollResult expectedResult =
        new ScrollResult()
            .setNumEntities(1)
            .setMetadata(testSearchResultMetadata())
            .setEntities(new SearchEntityArray(List.of(new SearchEntity().setEntity(urns.get(0)))));

    ArgumentCaptor<OperationContext> opContextCaptor =
        ArgumentCaptor.forClass(OperationContext.class);
    when(mockSearchService.scrollAcrossEntities(
            opContextCaptor.capture(),
            eq(List.of("dataset")),
            anyString(),
            nullable(Filter.class),
            any(),
            nullable(String.class),
            nullable(String.class),
            anyInt()))
        .thenReturn(expectedResult);
    when(mockEntityService.getEnvelopedVersionedAspects(
            any(OperationContext.class), anyMap(), eq(false)))
        .thenReturn(Map.of());

    mockMvc
        .perform(
            MockMvcRequestBuilders.post("/openapi/v3/entity/scroll")
                .content("{\"entities\":[\"dataset\"]}")
                .param("searchTemplate", "urn:li:searchTemplate:search")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful());

    SearchFlags flags = opContextCaptor.getValue().getSearchContext().getSearchFlags();
    assertEquals(flags.getSearchTemplate().toString(), "urn:li:searchTemplate:search");
  }

  @Test
  public void testScrollEntitiesWithMissingValueParam() throws Exception {
    List<Urn> TEST_URNS =
        List.of(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)"));

    ScrollResult expectedResult =
        new ScrollResult()
            .setNumEntities(1)
            .setMetadata(testSearchResultMetadata())
            .setEntities(
                new SearchEntityArray(
                    List.of(
                        new SearchEntity()
                            .setEntity(TEST_URNS.get(0))
                            .setExtraFields(
                                new StringMap(
                                    Collections.singletonMap("scrollId", "test-scroll-id"))))));

    // Capture the sort criteria passed to the SearchService
    ArgumentCaptor<List> sortCriteriaCaptor = ArgumentCaptor.forClass(List.class);

    when(mockSearchService.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataset")),
            anyString(),
            nullable(Filter.class),
            sortCriteriaCaptor.capture(),
            nullable(String.class),
            nullable(String.class),
            anyInt()))
        .thenReturn(expectedResult);

    // Execute request with sortCriteria containing missingValue parameter
    String requestBody =
        "{\n"
            + "  \"entities\": [\"dataset\"],\n"
            + "  \"sortCriteria\": [\n"
            + "    {\n"
            + "      \"field\": \"name\",\n"
            + "      \"order\": \"ASCENDING\",\n"
            + "      \"missingValue\": \"FIRST\"\n"
            + "    }\n"
            + "  ]\n"
            + "}";

    mockMvc
        .perform(
            MockMvcRequestBuilders.post("/openapi/v3/entity/scroll")
                .content(requestBody)
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful());

    // Verify missingValue is set on the pegasus SortCriterion
    List capturedSortCriteria = sortCriteriaCaptor.getValue();
    assertNotNull(capturedSortCriteria);
    assertTrue(capturedSortCriteria.size() > 0);
    com.linkedin.metadata.query.filter.SortCriterion captured =
        (com.linkedin.metadata.query.filter.SortCriterion) capturedSortCriteria.get(0);
    assertEquals("_first", captured.data().get("missingValue"));
  }

  @Test
  public void testScrollEntitiesWithPitKeepAlive() throws Exception {
    List<Urn> TEST_URNS =
        List.of(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)"));

    ScrollResult expectedResult =
        new ScrollResult()
            .setNumEntities(1)
            .setMetadata(testSearchResultMetadata())
            .setEntities(
                new SearchEntityArray(
                    List.of(
                        new SearchEntity()
                            .setEntity(TEST_URNS.get(0))
                            .setExtraFields(
                                new StringMap(
                                    Collections.singletonMap("scrollId", "test-scroll-id"))))))
            .setScrollId("test-scroll-id");

    when(mockSearchService.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataset")),
            anyString(),
            nullable(Filter.class),
            any(),
            nullable(String.class),
            eq("10m"),
            anyInt()))
        .thenReturn(expectedResult);

    when(mockEntityService.getEnvelopedVersionedAspects(
            any(OperationContext.class), anyMap(), eq(false)))
        .thenReturn(
            Map.of(
                TEST_URNS.get(0),
                List.of(
                    new EnvelopedAspect()
                        .setName("status")
                        .setValue(new Aspect(new Status().data())))));

    mockMvc
        .perform(
            MockMvcRequestBuilders.post("/openapi/v3/entity/scroll")
                .content("{\"entities\":[\"dataset\"]}")
                .param("pitKeepAlive", "10m")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful())
        .andExpect(MockMvcResultMatchers.jsonPath("$.scrollId").value("test-scroll-id"));
  }

  @Test
  public void testScrollEntitiesWithSliceParameters() throws Exception {
    List<Urn> TEST_URNS =
        List.of(
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)"),
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,2,PROD)"));

    ScrollResult expectedResult =
        new ScrollResult()
            .setNumEntities(2)
            .setMetadata(testSearchResultMetadata())
            .setEntities(
                new SearchEntityArray(
                    List.of(
                        new SearchEntity()
                            .setEntity(TEST_URNS.get(0))
                            .setExtraFields(
                                new StringMap(
                                    Collections.singletonMap("scrollId", "test-scroll-id-1"))),
                        new SearchEntity()
                            .setEntity(TEST_URNS.get(1))
                            .setExtraFields(
                                new StringMap(
                                    Collections.singletonMap("scrollId", "test-scroll-id"))))))
            .setScrollId("test-scroll-id");

    // Use ArgumentCaptor to capture the OperationContext and verify slice options
    ArgumentCaptor<OperationContext> opContextCaptor =
        ArgumentCaptor.forClass(OperationContext.class);

    when(mockSearchService.scrollAcrossEntities(
            opContextCaptor.capture(),
            eq(List.of("dataset")),
            anyString(),
            nullable(Filter.class),
            any(),
            nullable(String.class),
            nullable(String.class),
            anyInt()))
        .thenReturn(expectedResult);

    when(mockEntityService.getEnvelopedVersionedAspects(
            any(OperationContext.class), anyMap(), eq(false)))
        .thenReturn(
            Map.of(
                TEST_URNS.get(0),
                List.of(
                    new EnvelopedAspect()
                        .setName("status")
                        .setValue(new Aspect(new Status().data()))),
                TEST_URNS.get(1),
                List.of(
                    new EnvelopedAspect()
                        .setName("status")
                        .setValue(new Aspect(new Status().data())))));

    mockMvc
        .perform(
            MockMvcRequestBuilders.post("/openapi/v3/entity/scroll")
                .content("{\"entities\":[\"dataset\"]}")
                .param("sliceId", "0")
                .param("sliceMax", "2")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful())
        .andExpect(
            MockMvcResultMatchers.jsonPath("$.entities[0].urn").value(TEST_URNS.get(0).toString()))
        .andExpect(
            MockMvcResultMatchers.jsonPath("$.entities[1].urn").value(TEST_URNS.get(1).toString()));

    // Verify that slice options were properly set in the operation context
    OperationContext capturedOpContext = opContextCaptor.getValue();
    assertNotNull(capturedOpContext.getSearchContext().getSearchFlags().getSliceOptions());
    assertEquals(
        0,
        capturedOpContext.getSearchContext().getSearchFlags().getSliceOptions().getId().intValue());
    assertEquals(
        2,
        capturedOpContext
            .getSearchContext()
            .getSearchFlags()
            .getSliceOptions()
            .getMax()
            .intValue());
  }

  @Test
  public void testScrollEntitiesWithOnlyOneSliceParameter() throws Exception {
    List<Urn> TEST_URNS =
        List.of(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)"));

    ScrollResult expectedResult =
        new ScrollResult()
            .setMetadata(testSearchResultMetadata())
            .setNumEntities(1)
            .setEntities(
                new SearchEntityArray(
                    List.of(
                        new SearchEntity()
                            .setEntity(TEST_URNS.get(0))
                            .setExtraFields(
                                new StringMap(
                                    Collections.singletonMap("scrollId", "test-id-1"))))));

    // Use ArgumentCaptor to capture the OperationContext and verify no slice options
    ArgumentCaptor<OperationContext> opContextCaptor =
        ArgumentCaptor.forClass(OperationContext.class);

    when(mockSearchService.scrollAcrossEntities(
            opContextCaptor.capture(),
            eq(List.of("dataset")),
            anyString(),
            nullable(Filter.class),
            any(),
            nullable(String.class),
            nullable(String.class),
            anyInt()))
        .thenReturn(expectedResult);

    when(mockEntityService.getEnvelopedVersionedAspects(
            any(OperationContext.class), anyMap(), eq(false)))
        .thenReturn(
            Map.of(
                TEST_URNS.get(0),
                List.of(
                    new EnvelopedAspect()
                        .setName("status")
                        .setValue(new Aspect(new Status().data())))));

    // Test with only sliceId - should not set slice options
    mockMvc
        .perform(
            MockMvcRequestBuilders.post("/openapi/v3/entity/scroll")
                .content("{\"entities\":[\"dataset\"]}")
                .param("sliceId", "0")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful());

    // Verify that slice options were not set (both parameters are required)
    OperationContext capturedOpContext = opContextCaptor.getValue();
    assertNull(capturedOpContext.getSearchContext().getSearchFlags().getSliceOptions());
  }

  public void testEntityVersioningFeatureFlagDisabled() throws Exception {
    Urn TEST_URN = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)");
    Urn VERSION_SET_URN = UrnUtils.getUrn("urn:li:versionSet:test-version-set");

    FeatureFlags mockFeatureFlags = mock(FeatureFlags.class);
    when(configurationProvider.getFeatureFlags()).thenReturn(mockFeatureFlags);
    when(mockFeatureFlags.isEntityVersioning()).thenReturn(false);

    // Test linking version with disabled flag
    mockMvc
        .perform(
            MockMvcRequestBuilders.post(
                    String.format(
                        "/openapi/v3/entity/versioning/%s/relationship/versionOf/%s",
                        VERSION_SET_URN, TEST_URN))
                .content("{}")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is4xxClientError())
        .andExpect(
            result -> {
              assertTrue(result.getResolvedException() instanceof IllegalArgumentException);
              assertTrue(
                  result
                      .getResolvedException()
                      .getMessage()
                      .contains(
                          "Version Set urn urn:li:dataset:invalid-version-set must be of type Version Set."));
            });

    // Test unlinking version with disabled flag
    mockMvc
        .perform(
            MockMvcRequestBuilders.delete(
                    String.format(
                        "/openapi/v3/entity/versioning/%s/relationship/versionOf/%s",
                        VERSION_SET_URN, TEST_URN))
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is4xxClientError())
        .andExpect(
            result -> {
              assertTrue(result.getResolvedException() instanceof IllegalArgumentException);
              assertTrue(
                  result
                      .getResolvedException()
                      .getMessage()
                      .contains(
                          "Version Set urn urn:li:dataset:invalid-version-set must be of type Version Set."));
            });
  }

  @DataProvider
  public Object[][] snapshotErrorStatusCases() {
    return new Object[][] {
      {VersionSnapshotException.Code.NOT_FOUND, 404},
      {VersionSnapshotException.Code.LABEL_EXISTS, 409},
      {VersionSnapshotException.Code.STALE_LATEST, 409},
      {VersionSnapshotException.Code.HEAD_MODIFIED, 409},
      {VersionSnapshotException.Code.SNAPSHOT_TOO_LARGE, 413},
      {VersionSnapshotException.Code.INVALID_SNAPSHOT_POLICY, 500},
      {VersionSnapshotException.Code.RESERVED_LABEL, 400},
      {VersionSnapshotException.Code.FEATURE_DISABLED, 501},
    };
  }

  @Test(dataProvider = "snapshotErrorStatusCases")
  public void testCreateVersionSnapshotMapsCodeToHttpStatus(
      VersionSnapshotException.Code code, int expectedStatus) throws Exception {
    final EntityVersioningService service = mock(EntityVersioningService.class);
    when(service.createVersionSnapshot(any(), any(), any()))
        .thenThrow(new VersionSnapshotException(code, "refused"));
    final FeatureFlags flags = snapshottingFlags(true);
    when(configurationProvider.getFeatureFlags()).thenReturn(flags);

    final Object controller = AopTestUtils.getUltimateTargetObject(entityController);
    final Object previous = ReflectionTestUtils.getField(controller, "entityVersioningService");
    ReflectionTestUtils.setField(controller, "entityVersioningService", service);
    try {
      mockMvc
          .perform(
              MockMvcRequestBuilders.post(
                      "/openapi/v3/entity/versioning/snapshot/"
                          + "urn:li:dataset:(urn:li:dataPlatform:testPlatform,snap,PROD)")
                  .content("{}")
                  .contentType(MediaType.APPLICATION_JSON)
                  .accept(MediaType.APPLICATION_JSON))
          .andExpect(status().is(expectedStatus))
          .andExpect(MockMvcResultMatchers.jsonPath("$.error").value(code.name()));
    } finally {
      ReflectionTestUtils.setField(controller, "entityVersioningService", previous);
    }
  }

  private static final Urn SNAPSHOT_LIVE_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,snap,PROD)");
  private static final Urn SNAPSHOT_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,snap~1,PROD)");

  private interface MockMvcBlock {
    void run() throws Exception;
  }

  /**
   * Runs {@code block} with {@code service} as the controller's versioning service, snapshots on
   * and REST API authorization on, so {@link #stubAuthorizer} decides every check.
   */
  private void withSnapshotService(EntityVersioningService service, MockMvcBlock block)
      throws Exception {
    final FeatureFlags flags = snapshottingFlags(true);
    when(configurationProvider.getFeatureFlags()).thenReturn(flags);
    final Object controller = AopTestUtils.getUltimateTargetObject(entityController);
    final Object previous = ReflectionTestUtils.getField(controller, "entityVersioningService");
    ReflectionTestUtils.setField(controller, "entityVersioningService", service);
    // The authorization utilities read AuthUtil's static field directly, not its getter.
    final boolean previousAuthorization = AuthUtil.isRestApiAuthorizationEnabled();
    ReflectionTestUtils.setField(AuthUtil.class, "isRestApiAuthorizationEnabled", true);
    try {
      block.run();
    } finally {
      ReflectionTestUtils.setField(
          AuthUtil.class, "isRestApiAuthorizationEnabled", previousAuthorization);
      ReflectionTestUtils.setField(controller, "entityVersioningService", previous);
    }
  }

  private static boolean names(AuthorizationRequest request, Urn urn) {
    return request.getResourceSpec().isPresent()
        && urn.toString().equals(request.getResourceSpec().get().getEntity());
  }

  @Test
  public void testBatchResolveVersionsNeedsReadOnTheLiveEntities() throws Exception {
    final EntityVersioningService service = mock(EntityVersioningService.class);
    when(service.batchResolveVersions(any(), any()))
        .thenAnswer(
            inv -> {
              final List<BatchResolveItem> items = inv.getArgument(1);
              return items.stream()
                  .map(
                      i ->
                          BatchResolveResult.ok(
                              i, new ResolvedVersion(i.liveUrn(), i.version(), SNAPSHOT_URN)))
                  .toList();
            });
    final String body = String.format("[{\"urn\": \"%s\", \"version\": \"1\"}]", SNAPSHOT_LIVE_URN);

    withSnapshotService(
        service,
        () -> {
          stubAuthorizer(request -> !names(request, SNAPSHOT_LIVE_URN));
          mockMvc
              .perform(
                  MockMvcRequestBuilders.post("/openapi/v3/entity/versioning/resolve")
                      .content(body)
                      .contentType(MediaType.APPLICATION_JSON)
                      .accept(MediaType.APPLICATION_JSON))
              .andExpect(status().isForbidden());
          verify(service, never()).batchResolveVersions(any(), any());

          stubAuthorizer(request -> true);
          mockMvc
              .perform(
                  MockMvcRequestBuilders.post("/openapi/v3/entity/versioning/resolve")
                      .content(body)
                      .contentType(MediaType.APPLICATION_JSON)
                      .accept(MediaType.APPLICATION_JSON))
              .andExpect(status().isOk())
              .andExpect(
                  MockMvcResultMatchers.jsonPath("$[0].resolved.entityUrn")
                      .value(SNAPSHOT_URN.toString()));

          // A snapshot the caller may not read looks like a label that does not exist.
          stubAuthorizer(request -> !names(request, SNAPSHOT_URN));
          mockMvc
              .perform(
                  MockMvcRequestBuilders.post("/openapi/v3/entity/versioning/resolve")
                      .content(body)
                      .contentType(MediaType.APPLICATION_JSON)
                      .accept(MediaType.APPLICATION_JSON))
              .andExpect(status().isOk())
              .andExpect(MockMvcResultMatchers.jsonPath("$[0].resolved.entityUrn").doesNotExist())
              .andExpect(MockMvcResultMatchers.jsonPath("$[0].resolved.version").value("1"));
        });
  }

  @Test
  public void testBatchResolveVersionsRejectsANullItem() throws Exception {
    final EntityVersioningService service = mock(EntityVersioningService.class);

    withSnapshotService(
        service,
        () -> {
          stubAuthorizer(request -> true);
          mockMvc
              .perform(
                  MockMvcRequestBuilders.post("/openapi/v3/entity/versioning/resolve")
                      .content("[null]")
                      .contentType(MediaType.APPLICATION_JSON)
                      .accept(MediaType.APPLICATION_JSON))
              .andExpect(status().isBadRequest());
          verify(service, never()).batchResolveVersions(any(), any());
        });
  }

  @Test
  public void testListCurrentVersionsNeedsReadOnTheEntityType() throws Exception {
    final EntityVersioningService service = mock(EntityVersioningService.class);
    when(service.listCurrentVersions(any(), eq("dataset"), anyInt(), any()))
        .thenReturn(
            new CurrentVersionsPage(
                List.of(new ResolvedVersion(SNAPSHOT_LIVE_URN, "1", SNAPSHOT_URN)), null));

    withSnapshotService(
        service,
        () -> {
          stubAuthorizer(request -> false);
          mockMvc
              .perform(
                  MockMvcRequestBuilders.get("/openapi/v3/entity/versioning/current/dataset")
                      .accept(MediaType.APPLICATION_JSON))
              .andExpect(status().isForbidden());
          verify(service, never()).listCurrentVersions(any(), any(), anyInt(), any());

          stubAuthorizer(request -> true);
          mockMvc
              .perform(
                  MockMvcRequestBuilders.get("/openapi/v3/entity/versioning/current/dataset")
                      .accept(MediaType.APPLICATION_JSON))
              .andExpect(status().isOk())
              .andExpect(
                  MockMvcResultMatchers.jsonPath("$.results[0].urn")
                      .value(SNAPSHOT_LIVE_URN.toString()));

          // An entity, or its latest snapshot, that the caller may not read is left out.
          stubAuthorizer(request -> !names(request, SNAPSHOT_LIVE_URN));
          mockMvc
              .perform(
                  MockMvcRequestBuilders.get("/openapi/v3/entity/versioning/current/dataset")
                      .accept(MediaType.APPLICATION_JSON))
              .andExpect(status().isOk())
              .andExpect(MockMvcResultMatchers.jsonPath("$.results").isEmpty());
          stubAuthorizer(request -> !names(request, SNAPSHOT_URN));
          mockMvc
              .perform(
                  MockMvcRequestBuilders.get("/openapi/v3/entity/versioning/current/dataset")
                      .accept(MediaType.APPLICATION_JSON))
              .andExpect(status().isOk())
              .andExpect(MockMvcResultMatchers.jsonPath("$.results").isEmpty());
        });
  }

  @Test
  public void testListCurrentVersionsTakesTheTypeInAnyCaseAndRejectsAnUnknownOne()
      throws Exception {
    final EntityVersioningService service = mock(EntityVersioningService.class);
    when(service.listCurrentVersions(any(), eq("dataset"), anyInt(), any()))
        .thenReturn(new CurrentVersionsPage(List.of(), null));

    withSnapshotService(
        service,
        () -> {
          stubAuthorizer(request -> true);
          mockMvc
              .perform(
                  MockMvcRequestBuilders.get("/openapi/v3/entity/versioning/current/DATASET")
                      .accept(MediaType.APPLICATION_JSON))
              .andExpect(status().isOk());
          verify(service).listCurrentVersions(any(), eq("dataset"), anyInt(), any());

          mockMvc
              .perform(
                  MockMvcRequestBuilders.get("/openapi/v3/entity/versioning/current/notAType")
                      .accept(MediaType.APPLICATION_JSON))
              .andExpect(status().isBadRequest());
        });
  }

  @Test
  public void testResolveVersionChecksReadOnTheLiveEntityBeforeResolving() throws Exception {
    final EntityVersioningService service = mock(EntityVersioningService.class);

    withSnapshotService(
        service,
        () -> {
          stubAuthorizer(request -> !names(request, SNAPSHOT_LIVE_URN));
          mockMvc
              .perform(
                  MockMvcRequestBuilders.get(
                          "/openapi/v3/entity/versioning/resolve/" + SNAPSHOT_LIVE_URN)
                      .param("version", "1")
                      .accept(MediaType.APPLICATION_JSON))
              .andExpect(status().isForbidden());
          verify(service, never()).resolveVersion(any(), any(), any());
        });
  }

  @Test
  public void testResolveVersionToAnUnreadableVersionLooksMissing() throws Exception {
    final EntityVersioningService service = mock(EntityVersioningService.class);
    when(service.resolveVersion(any(), eq(SNAPSHOT_LIVE_URN), eq("1")))
        .thenReturn(new ResolvedVersion(SNAPSHOT_LIVE_URN, "1", SNAPSHOT_URN));

    withSnapshotService(
        service,
        () -> {
          stubAuthorizer(request -> !names(request, SNAPSHOT_URN));
          mockMvc
              .perform(
                  MockMvcRequestBuilders.get(
                          "/openapi/v3/entity/versioning/resolve/" + SNAPSHOT_LIVE_URN)
                      .param("version", "1")
                      .accept(MediaType.APPLICATION_JSON))
              .andExpect(status().isNotFound())
              .andExpect(MockMvcResultMatchers.header().doesNotExist("X-DataHub-Version"));
        });
  }

  private static final Urn SNAPSHOT_SET_URN = UrnUtils.getUrn("urn:li:versionSet:(abc,dataset)");

  private static MockHttpServletRequestBuilder deleteVersionSetRequest(Urn versionSet) {
    return MockMvcRequestBuilders.delete("/openapi/v3/entity/versioning/versionSet/" + versionSet)
        .accept(MediaType.APPLICATION_JSON);
  }

  private void storeSnapshotSetHead() {
    when(testAspectRetriever.getLatestAspectObject(
            any(), eq(SNAPSHOT_SET_URN), eq(VERSION_SET_PROPERTIES_ASPECT_NAME)))
        .thenReturn(new Aspect(new VersionSetProperties().setHead(SNAPSHOT_LIVE_URN).data()));
  }

  @Test
  public void testDeleteVersionSetNeedsDeleteOnTheSetAndItsHead() throws Exception {
    final EntityVersioningService service = mock(EntityVersioningService.class);
    storeSnapshotSetHead();

    withSnapshotService(
        service,
        () -> {
          for (Urn denied : List.of(SNAPSHOT_SET_URN, SNAPSHOT_LIVE_URN)) {
            stubAuthorizer(request -> !names(request, denied));
            mockMvc
                .perform(deleteVersionSetRequest(SNAPSHOT_SET_URN))
                .andExpect(status().isForbidden());
          }
          verify(service, never()).deleteVersionSet(any(), any(), anyBoolean(), any());
        });
  }

  @Test
  public void testDeleteVersionSetReturnsWhatWasDeleted() throws Exception {
    final EntityVersioningService service = mock(EntityVersioningService.class);
    storeSnapshotSetHead();
    when(service.deleteVersionSet(any(), eq(SNAPSHOT_SET_URN), eq(false), eq(SNAPSHOT_LIVE_URN)))
        .thenReturn(
            new VersionSetDeleteResult(
                SNAPSHOT_SET_URN, SNAPSHOT_LIVE_URN, List.of(SNAPSHOT_URN), 3, false, false));

    withSnapshotService(
        service,
        () -> {
          stubAuthorizer(request -> true);
          mockMvc
              .perform(deleteVersionSetRequest(SNAPSHOT_SET_URN))
              .andExpect(status().isOk())
              .andExpect(
                  MockMvcResultMatchers.jsonPath("$.versionSet").value(SNAPSHOT_SET_URN.toString()))
              .andExpect(
                  MockMvcResultMatchers.jsonPath("$.head").value(SNAPSHOT_LIVE_URN.toString()))
              .andExpect(
                  MockMvcResultMatchers.jsonPath("$.deletedSnapshots[0]")
                      .value(SNAPSHOT_URN.toString()))
              .andExpect(MockMvcResultMatchers.jsonPath("$.deletedColumnCopies").value(3))
              .andExpect(MockMvcResultMatchers.jsonPath("$.headDeleted").value(false))
              .andExpect(MockMvcResultMatchers.jsonPath("$.queued").value(false));
        });
  }

  @Test
  public void testDeleteVersionSetSaysWhenItIsQueued() throws Exception {
    final EntityVersioningService service = mock(EntityVersioningService.class);
    storeSnapshotSetHead();
    when(service.deleteVersionSet(any(), eq(SNAPSHOT_SET_URN), eq(false), eq(SNAPSHOT_LIVE_URN)))
        .thenReturn(VersionSetDeleteResult.queued(SNAPSHOT_SET_URN, SNAPSHOT_LIVE_URN));

    withSnapshotService(
        service,
        () -> {
          stubAuthorizer(request -> true);
          mockMvc
              .perform(deleteVersionSetRequest(SNAPSHOT_SET_URN))
              .andExpect(status().isOk())
              .andExpect(MockMvcResultMatchers.jsonPath("$.queued").value(true))
              .andExpect(MockMvcResultMatchers.jsonPath("$.deletedSnapshots").isEmpty());
        });
  }

  @Test
  public void testDeleteVersionSetErrors() throws Exception {
    final EntityVersioningService service = mock(EntityVersioningService.class);
    when(service.deleteVersionSet(any(), any(), eq(true), any()))
        .thenThrow(
            new VersionSnapshotException(VersionSnapshotException.Code.NOT_FOUND, "no such set"));
    when(service.deleteVersionSet(any(), any(), eq(false), any()))
        .thenThrow(
            new VersionSnapshotException(
                VersionSnapshotException.Code.NOT_SNAPSHOT_SET, "delete it directly"));

    withSnapshotService(
        service,
        () -> {
          stubAuthorizer(request -> true);
          mockMvc
              .perform(deleteVersionSetRequest(SNAPSHOT_SET_URN).param("deleteHead", "true"))
              .andExpect(status().isNotFound())
              .andExpect(MockMvcResultMatchers.jsonPath("$.error").value("NOT_FOUND"));
          mockMvc
              .perform(deleteVersionSetRequest(SNAPSHOT_SET_URN))
              .andExpect(status().isBadRequest())
              .andExpect(MockMvcResultMatchers.jsonPath("$.error").value("NOT_SNAPSHOT_SET"));
          mockMvc
              .perform(deleteVersionSetRequest(SNAPSHOT_LIVE_URN))
              .andExpect(status().isBadRequest());
        });
  }

  @Test
  public void testVersionSnapshotEndpointsRefusedWhenSnapshottingDisabled() throws Exception {
    final FeatureFlags flags = snapshottingFlags(false);
    when(configurationProvider.getFeatureFlags()).thenReturn(flags);
    mockMvc
        .perform(
            MockMvcRequestBuilders.get(
                    "/openapi/v3/entity/versioning/resolve/"
                        + "urn:li:dataset:(urn:li:dataPlatform:testPlatform,snap,PROD)")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isNotImplemented());
  }

  private static FeatureFlags snapshottingFlags(boolean snapshotting) {
    final FeatureFlags flags = mock(FeatureFlags.class);
    when(flags.isEntityVersioning()).thenReturn(true);
    when(flags.isEntitySnapshotting()).thenReturn(snapshotting);
    return flags;
  }

  @Test
  public void testInvalidVersionSetUrn() throws Exception {
    Urn TEST_URN = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)");
    String INVALID_VERSION_SET_URN = "urn:li:dataset:invalid-version-set";

    FeatureFlags mockFeatureFlags = mock(FeatureFlags.class);
    when(configurationProvider.getFeatureFlags()).thenReturn(mockFeatureFlags);
    when(mockFeatureFlags.isEntityVersioning()).thenReturn(true);

    // Test linking with invalid version set URN
    mockMvc
        .perform(
            MockMvcRequestBuilders.post(
                    String.format(
                        "/openapi/v3/entity/versioning/%s/relationship/versionOf/%s",
                        INVALID_VERSION_SET_URN, TEST_URN))
                .content("{}")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is4xxClientError())
        .andExpect(
            result -> {
              assertTrue(result.getResolvedException() instanceof IllegalArgumentException);
              assertTrue(
                  result
                      .getResolvedException()
                      .getMessage()
                      .contains(
                          "Version Set urn urn:li:dataset:invalid-version-set must be of type Version Set."));
            });

    // Test unlinking with invalid version set URN
    mockMvc
        .perform(
            MockMvcRequestBuilders.delete(
                    String.format(
                        "/openapi/v3/entity/versioning/%s/relationship/versionOf/%s",
                        INVALID_VERSION_SET_URN, TEST_URN))
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is4xxClientError())
        .andExpect(
            result -> {
              assertTrue(result.getResolvedException() instanceof IllegalArgumentException);
              assertTrue(
                  result
                      .getResolvedException()
                      .getMessage()
                      .contains(
                          "Version Set urn urn:li:dataset:invalid-version-set must be of type Version Set."));
            });
  }

  @Test
  public void testSystemMetadataAndHeadersParsing() throws Exception {
    // Test JSON with both systemMetadata and headers
    final String testBodyWithMetadataAndHeaders =
        "[\n"
            + "    {\n"
            + "      \"urn\": \"urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)\",\n"
            + "      \"status\": {\n"
            + "        \"value\": {\n"
            + "          \"removed\": false\n"
            + "        },\n"
            + "        \"systemMetadata\": {\n"
            + "          \"lastObserved\": 1234567890,\n"
            + "          \"runId\": \"test-run-id\"\n"
            + "        },\n"
            + "        \"headers\": {\n"
            + "          \"X-Custom-Header\": \"test-value\",\n"
            + "          \"X-Another-Header\": \"another-value\"\n"
            + "        }\n"
            + "      }\n"
            + "    }\n"
            + "]";

    // Test JSON without systemMetadata and headers
    final String testBodyWithoutMetadataAndHeaders =
        "[\n"
            + "    {\n"
            + "      \"urn\": \"urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)\",\n"
            + "      \"status\": {\n"
            + "        \"value\": {\n"
            + "          \"removed\": false\n"
            + "        }\n"
            + "      }\n"
            + "    }\n"
            + "]";

    // Test with metadata and headers
    AspectsBatch batchWithMetadata =
        entityController.toMCPBatch(
            opContext,
            testBodyWithMetadataAndHeaders,
            opContext.getSessionActorContext().getAuthentication().getActor());

    // Verify systemMetadata is correctly parsed
    SystemMetadata systemMetadata =
        batchWithMetadata.getMCPItems().get(0).getMetadataChangeProposal().getSystemMetadata();
    assertNotNull(systemMetadata);
    assertEquals(1234567890L, systemMetadata.getLastObserved().longValue());
    assertEquals("test-run-id", systemMetadata.getRunId());

    // Verify headers are correctly parsed
    Map<String, String> headers =
        batchWithMetadata.getMCPItems().get(0).getMetadataChangeProposal().getHeaders();
    assertNotNull(headers);
    assertEquals("test-value", headers.get("X-Custom-Header"));
    assertEquals("another-value", headers.get("X-Another-Header"));

    // Test without metadata and headers
    AspectsBatch batchWithoutMetadata =
        entityController.toMCPBatch(
            opContext,
            testBodyWithoutMetadataAndHeaders,
            opContext.getSessionActorContext().getAuthentication().getActor());

    // Verify systemMetadata has lastObserved even when not in input
    SystemMetadata metadataWithoutInput =
        batchWithoutMetadata.getMCPItems().get(0).getMetadataChangeProposal().getSystemMetadata();
    assertNotNull(metadataWithoutInput);
    assertNotNull(metadataWithoutInput.getLastObserved());
    assertEquals(
        metadataWithoutInput.getRunId(), "no-run-id-provided"); // Should be null since not provided

    // Verify headers are null when not present
    assertNull(batchWithoutMetadata.getMCPItems().get(0).getMetadataChangeProposal().getHeaders());
  }

  @Test
  public void testPatchEntity() throws Exception {
    Urn TEST_URN = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)");

    // Mock entity service response for patch
    when(mockEntityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), eq(false)))
        .thenAnswer(
            invocation -> {
              AspectsBatch batch = invocation.getArgument(1);

              // Extract information from the batch to create appropriate response
              List<IngestResult> results = new ArrayList<>();

              for (MCPItem item : batch.getMCPItems()) {
                // Create a response based on the input
                IngestResult result =
                    IngestResult.builder()
                        .urn(item.getUrn())
                        .request(item)
                        .result(
                            UpdateAspectResult.builder()
                                .urn(item.getUrn())
                                .auditStamp(item.getAuditStamp())
                                .newValue(
                                    new GlobalTags()
                                        .setTags(
                                            new TagAssociationArray(
                                                List.of(
                                                    new TagAssociation()
                                                        .setTag(
                                                            new TagUrn("urn:li:tag:other-tag"))))))
                                .newSystemMetadata(new SystemMetadata())
                                .build())
                        .sqlCommitted(true)
                        .isUpdate(true)
                        .publishedMCL(true)
                        .build();

                results.add(result);
              }

              return results;
            });

    // Test simple patch
    String patchBody =
        "[\n"
            + "    {\n"
            + "      \"urn\": \"urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)\",\n"
            + "      \"globalTags\": {\n"
            + "        \"value\": {\n"
            + "          \"patch\": [{\n"
            + "            \"op\": \"remove\",\n"
            + "            \"path\": \"/tags/urn:li:tag:tag-to-remove-id\""
            + "          }]\n"
            + "        }\n"
            + "      }\n"
            + "    }\n"
            + "]";

    mockMvc
        .perform(
            MockMvcRequestBuilders.patch("/openapi/v3/entity/dataset")
                .content(patchBody)
                .contentType("application/json-patch+json")
                .param("async", "false")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful())
        .andExpect(MockMvcResultMatchers.jsonPath("$[0].urn").value(TEST_URN.toString()));

    // Verify the correct change type was used
    verify(mockEntityService)
        .ingestProposal(any(OperationContext.class), batchCaptor.capture(), eq(false));
    AspectsBatch capturedBatch = batchCaptor.getValue();
    assertEquals(
        TEST_URN, capturedBatch.getMCPItems().get(0).getMetadataChangeProposal().getEntityUrn());
    assertEquals(
        ChangeType.PATCH,
        capturedBatch.getMCPItems().get(0).getMetadataChangeProposal().getChangeType());
  }

  @Test
  public void testPatchEntityWithArrayPrimaryKeys() throws Exception {
    Urn TEST_URN = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)");

    // Mock entity service for getting current aspect
    GlobalTags currentStatus =
        new GlobalTags()
            .setTags(
                new TagAssociationArray(
                    List.of(
                        new TagAssociation().setTag(new TagUrn("urn:li:tag:other-tag")),
                        new TagAssociation().setTag(new TagUrn("urn:li:tag:tag-to-remove-id")))));
    when(mockEntityService.getAspect(
            any(OperationContext.class), eq(TEST_URN), eq("globalTags"), eq(0L)))
        .thenReturn(currentStatus);

    // Mock entity service response for patch with array primary keys
    when(mockEntityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), eq(false)))
        .thenAnswer(
            invocation -> {
              AspectsBatch batch = invocation.getArgument(1);

              // Extract information from the batch to create appropriate response
              List<IngestResult> results = new ArrayList<>();

              for (MCPItem item : batch.getMCPItems()) {
                // Create a response based on the input
                IngestResult result =
                    IngestResult.builder()
                        .urn(item.getUrn())
                        .request(item)
                        .result(
                            UpdateAspectResult.builder()
                                .urn(item.getUrn())
                                .auditStamp(item.getAuditStamp())
                                .newValue(
                                    new GlobalTags()
                                        .setTags(
                                            new TagAssociationArray(
                                                List.of(
                                                    new TagAssociation()
                                                        .setTag(
                                                            new TagUrn("urn:li:tag:other-tag"))))))
                                .newSystemMetadata(new SystemMetadata())
                                .build())
                        .sqlCommitted(true)
                        .build();

                results.add(result);
              }

              return results;
            });

    // Test patch with array primary keys
    String patchWithArrayPrimaryKeysBody =
        "[\n"
            + "    {\n"
            + "      \"urn\": \"urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)\",\n"
            + "      \"globalTags\": {\n"
            + "        \"value\": {\n"
            + "          \"patch\": [{\n"
            + "            \"op\": \"remove\",\n"
            + "            \"path\": \"/tags/urn:li:tag:tag-to-remove-id\"\n"
            + "          }],\n"
            + "          \"arrayPrimaryKeys\": {\n"
            + "            \"tags\": [\"tag\"]\n"
            + "          }\n"
            + "        }\n"
            + "      }\n"
            + "    }\n"
            + "]";

    mockMvc
        .perform(
            MockMvcRequestBuilders.patch("/openapi/v3/entity/dataset")
                .content(patchWithArrayPrimaryKeysBody)
                .contentType("application/json-patch+json")
                .param("async", "false")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful())
        .andExpect(MockMvcResultMatchers.jsonPath("$[0].urn").value(TEST_URN.toString()));

    // Verify that the upsert was used for array primary keys
    verify(mockEntityService, times(1))
        .ingestProposal(any(OperationContext.class), batchCaptor.capture(), eq(false));
    AspectsBatch capturedBatch = batchCaptor.getAllValues().get(0);
    assertEquals(
        ChangeType.PATCH,
        capturedBatch.getMCPItems().get(0).getMetadataChangeProposal().getChangeType());
  }

  @Test
  public void testPatchEntityWithoutPatchField() throws Exception {
    // Test patch without the required patch field
    String invalidPatchBody =
        "[\n"
            + "    {\n"
            + "      \"urn\": \"urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)\",\n"
            + "      \"globalTags\": {\n"
            + "        \"value\": {\n"
            + "          \"tags\": []\n"
            + "        }\n"
            + "      }\n"
            + "    }\n"
            + "]";

    mockMvc
        .perform(
            MockMvcRequestBuilders.patch("/openapi/v3/entity/dataset")
                .content(invalidPatchBody)
                .contentType("application/json-patch+json")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is4xxClientError())
        .andExpect(
            result -> {
              assertTrue(result.getResolvedException() instanceof IllegalArgumentException);
              assertTrue(
                  result.getResolvedException().getMessage().contains("Missing `patch` field"));
            });
  }

  @Test
  public void testPatchEntityWithSystemMetadata() throws Exception {
    Urn TEST_URN = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)");

    // Mock entity service response
    when(mockEntityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), eq(true)))
        .thenAnswer(
            invocation -> {
              AspectsBatch batch = invocation.getArgument(1);

              // Extract information from the batch to create appropriate response
              List<IngestResult> results = new ArrayList<>();

              for (MCPItem item : batch.getMCPItems()) {
                // Create a response based on the input
                IngestResult result =
                    IngestResult.builder()
                        .urn(item.getUrn())
                        .request(item)
                        .publishedMCP(true)
                        .build();

                results.add(result);
              }

              return results;
            });

    // Test patch with system metadata
    String patchWithMetadataBody =
        "[\n"
            + "    {\n"
            + "      \"urn\": \"urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)\",\n"
            + "      \"globalTags\": {\n"
            + "        \"value\": {\n"
            + "          \"patch\": [{\n"
            + "            \"op\": \"remove\",\n"
            + "            \"path\": \"/tags/urn:li:tag:tag-to-remove-id\"\n"
            + "          }]\n"
            + "        },\n"
            + "        \"systemMetadata\": {\n"
            + "          \"runId\": \"test-run-id\"\n"
            + "        }\n"
            + "      }\n"
            + "    }\n"
            + "]";

    mockMvc
        .perform(
            MockMvcRequestBuilders.patch("/openapi/v3/entity/dataset")
                .content(patchWithMetadataBody)
                .contentType("application/json-patch+json")
                .param("async", "true")
                .param("systemMetadata", "true")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful());

    // Verify the system metadata was properly captured in the batch
    verify(mockEntityService)
        .ingestProposal(any(OperationContext.class), batchCaptor.capture(), eq(true));
    AspectsBatch capturedBatch = batchCaptor.getValue();
    SystemMetadata metadata =
        capturedBatch.getMCPItems().get(0).getMetadataChangeProposal().getSystemMetadata();
    assertNotNull(metadata);
    assertEquals("test-run-id", metadata.getRunId());
  }

  @Test
  public void testPatchEntityAsyncMode() throws Exception {
    Urn TEST_URN = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)");

    // Mock entity service response
    when(mockEntityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), eq(true)))
        .thenAnswer(
            invocation -> {
              AspectsBatch batch = invocation.getArgument(1);

              // Extract information from the batch to create appropriate response
              List<IngestResult> results = new ArrayList<>();

              for (MCPItem item : batch.getMCPItems()) {
                // Create a response based on the input
                IngestResult result =
                    IngestResult.builder()
                        .urn(item.getUrn())
                        .request(item)
                        .publishedMCP(true)
                        .build();

                results.add(result);
              }

              return results;
            });

    // Test patch in async mode
    String patchBody =
        "[\n"
            + "    {\n"
            + "      \"urn\": \"urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)\",\n"
            + "      \"globalTags\": {\n"
            + "        \"value\": {\n"
            + "          \"patch\": [{\n"
            + "            \"op\": \"remove\",\n"
            + "            \"path\": \"/tags/urn:li:tag:tag-to-remove-id\"\n"
            + "          }]\n"
            + "        }\n"
            + "      }\n"
            + "    }\n"
            + "]";

    mockMvc
        .perform(
            MockMvcRequestBuilders.patch("/openapi/v3/entity/dataset")
                .content(patchBody)
                .contentType("application/json-patch+json")
                .param("async", "true")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isAccepted());
  }

  @Test
  public void testPatchEntityWithAlternateValidation() throws Exception {
    Urn TEST_URN = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)");

    // Enable Alternative MCP Validation via mock
    OperationContext opContextSpy = spy(opContext);
    ValidationContext mockValidationContext = mock(ValidationContext.class);
    when(mockValidationContext.isAlternateValidation()).thenReturn(true);
    when(opContextSpy.getValidationContext()).thenReturn(mockValidationContext);

    // Mock to use our spy context
    Authentication mockAuth = mock(Authentication.class);
    Actor mockActor = new Actor(ActorType.USER, "datahub");
    when(mockAuth.getActor()).thenReturn(mockActor);
    AuthenticationContext.setAuthentication(mockAuth);

    // Setup entity service mock
    when(mockEntityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), eq(false)))
        .thenAnswer(
            invocation -> {
              AspectsBatch batch = invocation.getArgument(1);

              // Extract information from the batch to create appropriate response
              List<IngestResult> results = new ArrayList<>();

              for (MCPItem item : batch.getMCPItems()) {
                // Create a response based on the input
                IngestResult result =
                    IngestResult.builder()
                        .urn(item.getUrn())
                        .request(item)
                        .publishedMCP(true)
                        .build();

                results.add(result);
              }

              return results;
            });

    // Test patch with alternate validation
    String patchBody =
        "[\n"
            + "    {\n"
            + "      \"urn\": \"urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)\",\n"
            + "      \"globalTags\": {\n"
            + "        \"value\": {\n"
            + "          \"patch\": [{\n"
            + "            \"op\": \"remove\",\n"
            + "            \"path\": \"/tags/urn:li:tag:tag-to-remove-id\"\n"
            + "          }]\n"
            + "        }\n"
            + "      }\n"
            + "    }\n"
            + "]";

    // Create and directly use the AspectsBatch to bypass HTTP issues in testing
    AspectsBatch batch =
        entityController.toMCPBatch(opContextSpy, patchBody, mockActor, ChangeType.PATCH);

    // Verify the batch was created with the right properties
    assertNotNull(batch);
    assertEquals(1, batch.getMCPItems().size());

    MetadataChangeProposal mcp = batch.getMCPItems().get(0).getMetadataChangeProposal();
    assertEquals(ChangeType.PATCH, mcp.getChangeType());
    assertEquals(TEST_URN.toString(), mcp.getEntityUrn().toString());
    assertEquals("globalTags", mcp.getAspectName());

    // Verify the patch was properly serialized
    assertNotNull(mcp.getAspect());

    // Reset validation context for subsequent tests
    when(mockValidationContext.isAlternateValidation()).thenReturn(false);
  }

  @Test
  public void testPatchEntityWithComplexOperations() throws Exception {
    Urn TEST_URN = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)");

    // Mock entity service response
    when(mockEntityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), eq(false)))
        .thenAnswer(
            invocation -> {
              AspectsBatch batch = invocation.getArgument(1);

              // Extract information from the batch to create appropriate response
              List<IngestResult> results = new ArrayList<>();

              for (MCPItem item : batch.getMCPItems()) {
                // Create a response based on the input
                IngestResult result =
                    IngestResult.builder()
                        .urn(item.getUrn())
                        .request(item)
                        .result(
                            UpdateAspectResult.builder()
                                .urn(item.getUrn())
                                .auditStamp(item.getAuditStamp())
                                .newValue(
                                    new Ownership()
                                        .setOwners(
                                            new OwnerArray(
                                                List.of(
                                                    new Owner()
                                                        .setOwner(
                                                            UrnUtils.getUrn(
                                                                "urn:li:corpuser:testuser"))
                                                        .setTypeUrn(
                                                            UrnUtils.getUrn(
                                                                "urn:li:ownershipType:__system__technical_owner"))
                                                        .setSource(
                                                            new OwnershipSource()
                                                                .setType(
                                                                    OwnershipSourceType.MANUAL))))))
                                .newSystemMetadata(new SystemMetadata())
                                .build())
                        .sqlCommitted(true)
                        .build();

                results.add(result);
              }

              return results;
            });

    // Test patch with complex operations (array add)
    String complexPatchBody =
        "[\n"
            + "    {\n"
            + "      \"urn\": \"urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)\",\n"
            + "      \"ownership\": {\n"
            + "        \"value\": {\n"
            + "          \"patch\": [{\n"
            + "            \"op\": \"add\",\n"
            + "            \"path\": \"/owners\",\n"
            + "            \"value\": {\n"
            + "              \"owner\": \"urn:li:corpuser:testuser\",\n"
            + "              \"typeUrn\": \"urn:li:ownershipType:__system__technical_owner\",\n"
            + "              \"source\": {\n"
            + "                \"type\": \"MANUAL\"\n"
            + "              }\n"
            + "            }\n"
            + "          }]\n"
            + "        }\n"
            + "      }\n"
            + "    }\n"
            + "]";

    mockMvc
        .perform(
            MockMvcRequestBuilders.patch("/openapi/v3/entity/dataset")
                .content(complexPatchBody)
                .contentType("application/json-patch+json")
                .param("async", "false")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful())
        .andExpect(MockMvcResultMatchers.jsonPath("$[0].urn").value(TEST_URN.toString()));

    // Verify the patch operation was correctly captured
    verify(mockEntityService)
        .ingestProposal(any(OperationContext.class), batchCaptor.capture(), eq(false));
    AspectsBatch capturedBatch = batchCaptor.getValue();
    MetadataChangeProposal mcp = capturedBatch.getMCPItems().get(0).getMetadataChangeProposal();

    // Verify patch properties
    assertEquals(ChangeType.PATCH, mcp.getChangeType());
    assertEquals("ownership", mcp.getAspectName());
    assertNotNull(mcp.getAspect());

    // Verify it's a PatchItem in the batch (more specific verification would require
    // parsing the ByteString which is complex in a test)
    assertTrue(capturedBatch.getMCPItems().get(0).getClass().getSimpleName().contains("PatchItem"));
  }

  @Test
  public void testPatchEntityWithHeaders() throws Exception {
    Urn TEST_URN = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)");

    // Mock entity service response
    when(mockEntityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), eq(false)))
        .thenAnswer(
            invocation -> {
              AspectsBatch batch = invocation.getArgument(1);

              // Extract information from the batch to create appropriate response
              List<IngestResult> results = new ArrayList<>();

              for (MCPItem item : batch.getMCPItems()) {
                // Create a response based on the input
                IngestResult result =
                    IngestResult.builder()
                        .urn(item.getUrn())
                        .request(item)
                        .result(
                            UpdateAspectResult.builder()
                                .urn(item.getUrn())
                                .auditStamp(item.getAuditStamp())
                                .newValue(
                                    new GlobalTags()
                                        .setTags(
                                            new TagAssociationArray(
                                                List.of(
                                                    new TagAssociation()
                                                        .setTag(
                                                            new TagUrn("urn:li:tag:other-tag"))))))
                                .newSystemMetadata(new SystemMetadata())
                                .build())
                        .sqlCommitted(true)
                        .build();

                results.add(result);
              }

              return results;
            });

    // Test patch with headers
    String patchWithHeadersBody =
        "[\n"
            + "    {\n"
            + "      \"urn\": \"urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)\",\n"
            + "      \"globalTags\": {\n"
            + "        \"value\": {\n"
            + "          \"patch\": [{\n"
            + "            \"op\": \"remove\",\n"
            + "            \"path\": \"/tags/urn:li:tag:tag-to-remove-id\"\n"
            + "          }]\n"
            + "        },\n"
            + "        \"headers\": {\n"
            + "          \"X-Custom-Header\": \"test-value\",\n"
            + "          \"X-Version-Match\": \"123\"\n"
            + "        }\n"
            + "      }\n"
            + "    }\n"
            + "]";

    mockMvc
        .perform(
            MockMvcRequestBuilders.patch("/openapi/v3/entity/dataset")
                .content(patchWithHeadersBody)
                .contentType("application/json-patch+json")
                .param("async", "false")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful())
        .andExpect(MockMvcResultMatchers.jsonPath("$[0].urn").value(TEST_URN.toString()));

    // Verify the headers were properly captured in the batch
    verify(mockEntityService)
        .ingestProposal(any(OperationContext.class), batchCaptor.capture(), eq(false));
    AspectsBatch capturedBatch = batchCaptor.getValue();
    MetadataChangeProposal mcp = capturedBatch.getMCPItems().get(0).getMetadataChangeProposal();

    // Verify headers were properly processed
    StringMap headers = mcp.getHeaders();
    assertNotNull(headers);
    assertEquals("test-value", headers.get("X-Custom-Header"));
    assertEquals("123", headers.get("X-Version-Match"));
  }

  @Test
  public void testScrollDoesNotMutateDefaultSearchFlags() throws Exception {
    List<Urn> TEST_URNS =
        List.of(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)"));

    ScrollResult expectedResult =
        new ScrollResult()
            .setNumEntities(1)
            .setMetadata(testSearchResultMetadata())
            .setEntities(
                new SearchEntityArray(
                    List.of(
                        new SearchEntity()
                            .setEntity(TEST_URNS.get(0))
                            .setExtraFields(
                                new StringMap(
                                    Collections.singletonMap("scrollId", "test-scroll-id"))))))
            .setScrollId("test-scroll-id");

    ArgumentCaptor<OperationContext> opContextCaptor =
        ArgumentCaptor.forClass(OperationContext.class);

    when(mockSearchService.scrollAcrossEntities(
            opContextCaptor.capture(),
            eq(List.of("dataset")),
            anyString(),
            nullable(com.linkedin.metadata.query.filter.Filter.class),
            any(),
            nullable(String.class),
            nullable(String.class),
            anyInt()))
        .thenReturn(expectedResult);

    when(mockEntityService.getEnvelopedVersionedAspects(
            any(OperationContext.class), anyMap(), eq(false)))
        .thenReturn(
            Map.of(
                TEST_URNS.get(0),
                List.of(
                    new EnvelopedAspect()
                        .setName("status")
                        .setValue(new Aspect(new Status().data())))));

    mockMvc
        .perform(
            MockMvcRequestBuilders.post("/openapi/v3/entity/scroll")
                .content("{\"entities\":[\"dataset\"]}")
                .param("skipCache", "true")
                .param("includeSoftDelete", "true")
                .param("sliceId", "1")
                .param("sliceMax", "5")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful());

    OperationContext capturedOpContext = opContextCaptor.getValue();
    SearchFlags capturedFlags = capturedOpContext.getSearchContext().getSearchFlags();

    assertTrue(capturedFlags.isSkipCache());
    assertTrue(capturedFlags.isIncludeSoftDeleted());
    assertNotNull(capturedFlags.getSliceOptions());
    assertEquals(1, capturedFlags.getSliceOptions().getId().intValue());
    assertEquals(5, capturedFlags.getSliceOptions().getMax().intValue());

    mockMvc
        .perform(
            MockMvcRequestBuilders.post("/openapi/v3/entity/scroll")
                .content("{\"entities\":[\"dataset\"]}")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().is2xxSuccessful());

    capturedOpContext = opContextCaptor.getValue();
    capturedFlags = capturedOpContext.getSearchContext().getSearchFlags();
    assertFalse(capturedFlags.isSkipCache());
    assertFalse(capturedFlags.isIncludeSoftDeleted());
    assertNull(capturedFlags.getSliceOptions());
  }

  @Test
  public void testPatchEntityBatchAuthAllowed() throws Exception {
    Urn testUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,batch-auth,PROD)");
    stubIngestProposalReturningUrn(testUrn);

    try (MockedStatic<EntityAuthorizationUtils> authUtils =
        Mockito.mockStatic(EntityAuthorizationUtils.class)) {
      authUtils
          .when(() -> EntityAuthorizationUtils.isAPIAuthorizedBatchItems(any(), any()))
          .thenAnswer(
              invocation -> {
                Collection<? extends BatchItem> items = invocation.getArgument(1);
                return items.stream()
                    .map(item -> Pair.of((BatchItem) item, HttpStatus.SC_OK))
                    .collect(Collectors.toList());
              });

      mockMvc
          .perform(
              MockMvcRequestBuilders.patch("/openapi/v3/entity/dataset")
                  .content(statusRemovedFalsePatchBody(testUrn))
                  .contentType("application/json-patch+json")
                  .param("async", "false")
                  .accept(MediaType.APPLICATION_JSON))
          .andExpect(status().is2xxSuccessful())
          .andExpect(MockMvcResultMatchers.jsonPath("$[0].urn").value(testUrn.toString()));
    }

    verify(mockEntityService)
        .ingestProposal(any(OperationContext.class), any(AspectsBatch.class), eq(false));
  }

  @Test
  public void testPatchEntityBatchAuthDenied() throws Exception {
    Urn testUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,batch-auth-deny,PROD)");

    try (MockedStatic<EntityAuthorizationUtils> authUtils =
        Mockito.mockStatic(EntityAuthorizationUtils.class)) {
      authUtils
          .when(() -> EntityAuthorizationUtils.isAPIAuthorizedBatchItems(any(), any()))
          .thenAnswer(
              invocation -> {
                Collection<? extends BatchItem> items = invocation.getArgument(1);
                return items.stream()
                    .map(item -> Pair.of((BatchItem) item, HttpStatus.SC_FORBIDDEN))
                    .collect(Collectors.toList());
              });

      mockMvc
          .perform(
              MockMvcRequestBuilders.patch("/openapi/v3/entity/dataset")
                  .content(statusRemovedFalsePatchBody(testUrn))
                  .contentType("application/json-patch+json")
                  .param("async", "false")
                  .accept(MediaType.APPLICATION_JSON))
          .andExpect(status().isForbidden());
    }

    verify(mockEntityService, times(0))
        .ingestProposal(any(OperationContext.class), any(AspectsBatch.class), anyBoolean());
  }

  @Test
  public void testSingleAspectEndpointsRejectUnknownAspect() throws Exception {
    // An aspect written by a newer version (e.g. before a rollback) is unknown here: every
    // single-aspect endpoint must answer 400, not 500 and not a silent 200.
    reset(authorizerChain);
    AuthorizerChainTestSupport.stubAllowViaOperationContextAuthorizer(authorizerChain);
    reset(mockEntityService);
    String path =
        "/openapi/v3/entity/dataset/urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)";

    mockMvc
        .perform(
            MockMvcRequestBuilders.post(path + "/futureAspect")
                .content("{\"value\":{\"x\":1}}")
                .contentType(MediaType.APPLICATION_JSON)
                .param("async", "false")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isBadRequest());

    mockMvc
        .perform(
            MockMvcRequestBuilders.patch(path + "/futureAspect")
                .content("{\"patch\":[{\"op\":\"add\",\"path\":\"/x\",\"value\":1}]}")
                .contentType(MediaType.APPLICATION_JSON)
                .param("async", "false")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isBadRequest());

    mockMvc
        .perform(
            MockMvcRequestBuilders.delete(path + "/futureAspect")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isBadRequest());

    mockMvc
        .perform(
            MockMvcRequestBuilders.delete(path)
                // A known aspect next to the unknown one must not be deleted either.
                .param("aspects", "status,futureAspect")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isBadRequest());

    verify(mockEntityService, never())
        .ingestProposal(any(OperationContext.class), any(AspectsBatch.class), anyBoolean());
    verify(mockEntityService, never())
        .deleteAspect(any(), anyString(), any(), anyMap(), anyBoolean());
    verify(mockEntityService, never()).deleteUrn(any(), any());
  }

  @Test
  public void testStrictHandlingDeleteOfUnknownAspectIsANoOp() throws Exception {
    // Without tolerance an unknown aspect name is ignored and the request succeeds, as before.
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    reset(authorizerChain);
    AuthorizerChainTestSupport.stubAllowViaOperationContextAuthorizer(authorizerChain);
    reset(mockEntityService);

    mockMvc
        .perform(
            MockMvcRequestBuilders.delete(
                    "/openapi/v3/entity/dataset/"
                        + "urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)/futureAspect")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isOk());

    verify(mockEntityService, never())
        .deleteAspect(any(), anyString(), any(), anyMap(), anyBoolean());
  }

  @Test
  public void testDeleteKnownAspectDeletesIt() throws Exception {
    reset(authorizerChain);
    AuthorizerChainTestSupport.stubAllowViaOperationContextAuthorizer(authorizerChain);
    reset(mockEntityService);
    String urn = "urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)";

    mockMvc
        .perform(
            MockMvcRequestBuilders.delete("/openapi/v3/entity/dataset/" + urn + "/status")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isOk());

    verify(mockEntityService)
        .deleteAspect(any(), eq(urn), eq(STATUS_ASPECT_NAME), anyMap(), eq(true));
  }

  @Test
  public void testDeleteKnownTimeseriesAspectDeletesLatestValue() throws Exception {
    reset(authorizerChain);
    AuthorizerChainTestSupport.stubAllowViaOperationContextAuthorizer(authorizerChain);
    reset(mockEntityService, mockTimeseriesAspectService);
    Urn urn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)");
    com.linkedin.metadata.aspect.EnvelopedAspect latest =
        new com.linkedin.metadata.aspect.EnvelopedAspect()
            .setAspect(
                com.linkedin.metadata.utils.GenericRecordUtils.serializeAspect(
                    new DatasetProfile().setTimestampMillis(1234L)));
    when(mockTimeseriesAspectService.getLatestTimeseriesAspectValues(
            any(), eq(Set.of(urn)), eq(Set.of(DATASET_PROFILE_ASPECT_NAME)), any()))
        .thenReturn(Map.of(urn, Map.of(DATASET_PROFILE_ASPECT_NAME, latest)));

    mockMvc
        .perform(
            MockMvcRequestBuilders.delete(
                    "/openapi/v3/entity/dataset/" + urn + "/" + DATASET_PROFILE_ASPECT_NAME)
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isOk());

    verify(mockTimeseriesAspectService)
        .deleteAspectValues(
            any(), eq(DATASET_ENTITY_NAME), eq(DATASET_PROFILE_ASPECT_NAME), any(Filter.class));
    verify(mockEntityService, never())
        .deleteAspect(any(), anyString(), anyString(), anyMap(), anyBoolean());
  }

  /**
   * Deleting an assertion's run history removes timeseries values without an aspect write the
   * assertion validator sees, so the endpoint itself requires Edit Assertions on the assets the
   * assertion checks, as deleting the assertion does.
   */
  @Test
  public void testDeleteAssertionRunEventNeedsEditAssertionsOnTarget() throws Exception {
    Urn assertionUrn = UrnUtils.getUrn("urn:li:assertion:run-history-delete");
    Urn datasetUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:testPlatform,run_history,PROD)");
    reset(mockEntityService, mockTimeseriesAspectService);
    when(testAspectRetriever.getLatestAspectObjects(
            any(), eq(Set.of(assertionUrn)), eq(Set.of(ASSERTION_INFO_ASPECT_NAME))))
        .thenReturn(
            Map.of(
                assertionUrn,
                Map.of(
                    ASSERTION_INFO_ASPECT_NAME,
                    new Aspect(
                        new AssertionInfo()
                            .setType(AssertionType.DATASET)
                            .setEntityUrn(datasetUrn)
                            .data()))));
    // A live target; run history of an assertion whose target is gone may be deleted freely.
    when(testAspectRetriever.entityExists(any(), eq(Set.of(datasetUrn))))
        .thenReturn(Map.of(datasetUrn, true));
    com.linkedin.metadata.aspect.EnvelopedAspect latest =
        new com.linkedin.metadata.aspect.EnvelopedAspect()
            .setAspect(
                com.linkedin.metadata.utils.GenericRecordUtils.serializeAspect(
                    new AssertionRunEvent()
                        .setTimestampMillis(1234L)
                        .setRunId("run")
                        .setAssertionUrn(assertionUrn)
                        .setAsserteeUrn(datasetUrn)
                        .setStatus(AssertionRunStatus.COMPLETE)));
    when(mockTimeseriesAspectService.getLatestTimeseriesAspectValues(
            any(), eq(Set.of(assertionUrn)), eq(Set.of(ASSERTION_RUN_EVENT_ASPECT_NAME)), any()))
        .thenReturn(Map.of(assertionUrn, Map.of(ASSERTION_RUN_EVENT_ASPECT_NAME, latest)));
    String path =
        "/openapi/v3/entity/assertion/" + assertionUrn + "/" + ASSERTION_RUN_EVENT_ASPECT_NAME;

    try (MockedStatic<AuthUtil> authUtil =
        Mockito.mockStatic(AuthUtil.class, Mockito.CALLS_REAL_METHODS)) {
      authUtil.when(AuthUtil::isRestApiAuthorizationEnabled).thenReturn(true);
      // Delete Entity on the assertion, but no Edit Assertions or Edit Entity on the dataset.
      stubAuthorizer(
          request ->
              !(request.getResourceSpec().isPresent()
                  && datasetUrn.toString().equals(request.getResourceSpec().get().getEntity())
                  && (PoliciesConfig.EDIT_ENTITY_PRIVILEGE.getType().equals(request.getPrivilege())
                      || PoliciesConfig.EDIT_ENTITY_ASSERTIONS_PRIVILEGE
                          .getType()
                          .equals(request.getPrivilege()))));
      mockMvc
          .perform(MockMvcRequestBuilders.delete(path).accept(MediaType.APPLICATION_JSON))
          .andExpect(status().isForbidden());
      verify(mockTimeseriesAspectService, never())
          .deleteAspectValues(any(), anyString(), anyString(), any(Filter.class));

      stubAuthorizer(request -> true);
      mockMvc
          .perform(MockMvcRequestBuilders.delete(path).accept(MediaType.APPLICATION_JSON))
          .andExpect(status().isOk());
      verify(mockTimeseriesAspectService)
          .deleteAspectValues(
              any(), eq("assertion"), eq(ASSERTION_RUN_EVENT_ASPECT_NAME), any(Filter.class));
    }
  }

  private void stubAuthorizer(java.util.function.Predicate<AuthorizationRequest> allowed) {
    reset(authorizerChain);
    org.mockito.stubbing.Answer<AuthorizationResult> answer =
        invocation -> {
          AuthorizationRequest request = invocation.getArgument(0);
          return new AuthorizationResult(
              request,
              allowed.test(request)
                  ? AuthorizationResult.Type.ALLOW
                  : AuthorizationResult.Type.DENY,
              "");
        };
    when(authorizerChain.authorize(any(AuthorizationRequest.class))).thenAnswer(answer);
    when(authorizerChain.authorize(
            any(AuthorizationRequest.class), any(Map.class), any(OperationContext.class)))
        .thenAnswer(answer);
  }

  @Test
  public void testCreateEntityUnknownAspectReturns400() throws Exception {
    String body =
        "[{"
            + "\"urn\":\"urn:li:tag:classification.public\","
            + "\"structuredProperties\":{\"value\":{\"properties\":[{"
            + "\"propertyUrn\":\"urn:li:structuredProperty:io.acryl.test.domain\","
            + "\"values\":[{\"string\":\"Finance\"}]}]}}}]";

    mockMvc
        .perform(
            MockMvcRequestBuilders.post("/openapi/v3/entity/tag")
                .content(body)
                .contentType(MediaType.APPLICATION_JSON)
                .param("async", "false")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isBadRequest())
        .andExpect(
            result -> {
              assertTrue(result.getResolvedException() instanceof IllegalArgumentException);
              String message = result.getResolvedException().getMessage();
              assertTrue(message.contains(STRUCTURED_PROPERTIES_ASPECT_NAME));
              assertTrue(message.contains("tag"));
            });

    verify(mockEntityService, never())
        .ingestProposal(any(OperationContext.class), any(AspectsBatch.class), anyBoolean());
  }

  @Test
  public void testToMCPBatchTagPropertiesStillIngests() throws Exception {
    String body =
        "[{\"urn\":\"urn:li:tag:test-tag\",\"tagProperties\":{\"value\":{\"name\":\"test-tag\"}}}]";

    AspectsBatch batch =
        entityController.toMCPBatch(
            opContext, body, opContext.getSessionActorContext().getAuthentication().getActor());

    assertEquals(1, batch.getMCPItems().size());
    assertEquals(TAG_PROPERTIES_ASPECT_NAME, batch.getMCPItems().get(0).getAspectName());
  }

  @Test
  public void testToMCPBatchDatasetStructuredPropertiesStillIngests() throws Exception {
    String body =
        "[{\"urn\":\"urn:li:dataset:(urn:li:dataPlatform:testPlatform,1,PROD)\","
            + "\"structuredProperties\":{\"value\":{\"properties\":[{"
            + "\"propertyUrn\":\"urn:li:structuredProperty:io.acryl.test.domain\","
            + "\"values\":[{\"string\":\"Finance\"}]}]}}}]";

    AspectsBatch batch =
        entityController.toMCPBatch(
            opContext, body, opContext.getSessionActorContext().getAuthentication().getActor());

    assertEquals(1, batch.getMCPItems().size());
    assertEquals(STRUCTURED_PROPERTIES_ASPECT_NAME, batch.getMCPItems().get(0).getAspectName());
  }

  @Test
  public void testToMCPBatchMixedUnknownAspectFailsEntireRequest() {
    String body =
        "["
            + "{\"urn\":\"urn:li:tag:valid-tag\",\"tagProperties\":{\"value\":{\"name\":\"valid-tag\"}}},"
            + "{\"urn\":\"urn:li:tag:invalid-tag\",\"structuredProperties\":{\"value\":{\"properties\":[]}}}"
            + "]";

    try {
      entityController.toMCPBatch(
          opContext, body, opContext.getSessionActorContext().getAuthentication().getActor());
      fail("Expected IllegalArgumentException for unknown aspect");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains(STRUCTURED_PROPERTIES_ASPECT_NAME));
      assertTrue(e.getMessage().contains("tag"));
    } catch (Exception e) {
      fail("Expected IllegalArgumentException, got " + e);
    }
  }

  @Test
  public void testToMCPBatchSkipsScrollIdDocumentKey() throws Exception {
    String body =
        "[{\"urn\":\"urn:li:tag:test-tag\",\"scrollId\":\"not-an-aspect\","
            + "\"tagProperties\":{\"value\":{\"name\":\"test-tag\"}}}]";

    AspectsBatch batch =
        entityController.toMCPBatch(
            opContext, body, opContext.getSessionActorContext().getAuthentication().getActor());

    assertEquals(1, batch.getMCPItems().size());
    assertEquals(TAG_PROPERTIES_ASPECT_NAME, batch.getMCPItems().get(0).getAspectName());
  }

  @Test
  public void testToMCPBatchAlternateValidationRejectsUnknownAspect() {
    OperationContext opContextSpy = spy(opContext);
    ValidationContext mockValidationContext = mock(ValidationContext.class);
    when(mockValidationContext.isAlternateValidation()).thenReturn(true);
    when(opContextSpy.getValidationContext()).thenReturn(mockValidationContext);

    String body =
        "["
            + "{\"urn\":\"urn:li:tag:valid-tag\",\"tagProperties\":{\"value\":{\"name\":\"valid-tag\"}}},"
            + "{\"urn\":\"urn:li:tag:invalid-tag\",\"structuredProperties\":{\"value\":{\"properties\":[]}}}"
            + "]";

    assertThrows(
        ValidationException.class,
        () ->
            entityController.toMCPBatch(
                opContextSpy,
                body,
                opContext.getSessionActorContext().getAuthentication().getActor()));
  }

  private static String statusRemovedFalsePatchBody(Urn urn) {
    return "[\n"
        + "    {\n"
        + "      \"urn\": \""
        + urn
        + "\",\n"
        + "      \"status\": {\n"
        + "        \"value\": {\n"
        + "          \"patch\": [{\n"
        + "            \"op\": \"add\",\n"
        + "            \"path\": \"/removed\",\n"
        + "            \"value\": false\n"
        + "          }]\n"
        + "        }\n"
        + "      }\n"
        + "    }\n"
        + "]";
  }

  @Test
  public void testCreateAspectSkippedByIfEntityExistsReturnsNoContent() throws Exception {
    reset(authorizerChain);
    AuthorizerChainTestSupport.stubAllowViaOperationContextAuthorizer(authorizerChain);
    reset(mockEntityService);
    when(mockEntityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), eq(false)))
        .thenReturn(List.of());

    mockMvc
        .perform(
            MockMvcRequestBuilders.post(
                    "/openapi/v3/entity/dataset/urn:li:dataset:(urn:li:dataPlatform:testPlatform,missing,PROD)/status")
                .content(
                    "{\"value\":{\"removed\":false},\"headers\":{\"If-Entity-Exists\":\"true\"}}")
                .contentType(MediaType.APPLICATION_JSON)
                .param("async", "false")
                .accept(MediaType.APPLICATION_JSON))
        .andExpect(status().isNoContent());

    ArgumentCaptor<AspectsBatch> batchCaptor = ArgumentCaptor.forClass(AspectsBatch.class);
    verify(mockEntityService)
        .ingestProposal(any(OperationContext.class), batchCaptor.capture(), eq(false));
    assertEquals(
        batchCaptor.getValue().getMCPItems().get(0).getHeader("If-Entity-Exists"),
        Optional.of("true"));
  }

  private void stubIngestProposalReturningUrn(Urn urn) {
    when(mockEntityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), eq(false)))
        .thenAnswer(
            invocation -> {
              AspectsBatch batch = invocation.getArgument(1);
              List<IngestResult> results = new ArrayList<>();
              for (MCPItem item : batch.getMCPItems()) {
                results.add(
                    IngestResult.builder()
                        .urn(item.getUrn())
                        .request(item)
                        .result(
                            UpdateAspectResult.builder()
                                .urn(item.getUrn())
                                .auditStamp(item.getAuditStamp())
                                .newValue(new Status().setRemoved(false))
                                .newSystemMetadata(new SystemMetadata())
                                .build())
                        .sqlCommitted(true)
                        .isUpdate(true)
                        .publishedMCL(true)
                        .build());
              }
              return results;
            });
  }

  private SearchResultMetadata testSearchResultMetadata() {
    AggregationMetadata aggregationMetadata = new AggregationMetadata();
    aggregationMetadata.setAggregations(new LongMap(Collections.singletonMap("testPlatform", 1L)));
    aggregationMetadata.setName("platform");
    return new SearchResultMetadata()
        .setAggregations(new AggregationMetadataArray(aggregationMetadata));
  }

  private void stubViewAuthorization(
      Urn documentUrn, Urn sourceUrn, boolean canViewDocument, boolean canViewSource) {
    reset(authorizerChain);
    when(authorizerChain.authorize(any(AuthorizationRequest.class)))
        .thenAnswer(
            invocation ->
                authorizationResult(
                    invocation.getArgument(0),
                    documentUrn,
                    sourceUrn,
                    canViewDocument,
                    canViewSource));
    when(authorizerChain.authorize(
            any(AuthorizationRequest.class), any(Map.class), any(OperationContext.class)))
        .thenAnswer(
            invocation ->
                authorizationResult(
                    invocation.getArgument(0),
                    documentUrn,
                    sourceUrn,
                    canViewDocument,
                    canViewSource));
  }

  private static AuthorizationResult authorizationResult(
      AuthorizationRequest request,
      Urn documentUrn,
      Urn sourceUrn,
      boolean canViewDocument,
      boolean canViewSource) {
    boolean allowed =
        request
            .getResourceSpec()
            .map(
                resource ->
                    (canViewDocument && documentUrn.toString().equals(resource.getEntity()))
                        || (canViewSource && sourceUrn.toString().equals(resource.getEntity())))
            .orElse(false);
    return new AuthorizationResult(
        request,
        allowed ? AuthorizationResult.Type.ALLOW : AuthorizationResult.Type.DENY,
        "bridge document test");
  }

  /**
   * Stubs the authorizer chain to model an actor with general read access (VIEW_ENTITY_PAGE,
   * GET_ENTITY, ...) whose grant of the query-view privilege group (VIEW_ENTITY_QUERIES /
   * EDIT_ENTITY_QUERIES / EDIT_ENTITY) is controlled by {@code hasQueryViewPrivilege}.
   */
  private void stubQueryViewAuthorization(boolean hasQueryViewPrivilege) {
    Set<String> queryViewPrivileges =
        Set.of(
            PoliciesConfig.VIEW_ENTITY_QUERIES_PRIVILEGE.getType(),
            PoliciesConfig.EDIT_QUERIES_PRIVILEGE.getType(),
            PoliciesConfig.EDIT_ENTITY_PRIVILEGE.getType(),
            PoliciesConfig.VIEW_ALL_QUERIES_PRIVILEGE.getType());
    reset(authorizerChain);
    org.mockito.stubbing.Answer<AuthorizationResult> answer =
        invocation -> {
          AuthorizationRequest authRequest = invocation.getArgument(0);
          boolean allowed =
              hasQueryViewPrivilege || !queryViewPrivileges.contains(authRequest.getPrivilege());
          return new AuthorizationResult(
              authRequest,
              allowed ? AuthorizationResult.Type.ALLOW : AuthorizationResult.Type.DENY,
              "view entity queries test");
        };
    when(authorizerChain.authorize(any(AuthorizationRequest.class))).thenAnswer(answer);
    when(authorizerChain.authorize(
            any(AuthorizationRequest.class), any(Map.class), any(OperationContext.class)))
        .thenAnswer(answer);
  }

  private static Map<String, Aspect> querySubjectAspects(Urn subjectDatasetUrn) {
    QuerySubjects querySubjects =
        new QuerySubjects()
            .setSubjects(
                new QuerySubjectArray(List.of(new QuerySubject().setEntity(subjectDatasetUrn))));
    return Map.of(QUERY_SUBJECTS_ASPECT_NAME, new Aspect(querySubjects.data()));
  }

  private static com.linkedin.dataset.ViewProperties testViewProperties() {
    return new com.linkedin.dataset.ViewProperties()
        .setMaterialized(false)
        .setViewLanguage("SQL")
        .setViewLogic(TEST_VIEW_LOGIC);
  }

  private static QueryProperties testQueryProperties() {
    Urn actorUrn = UrnUtils.getUrn("urn:li:corpuser:datahub");
    return new QueryProperties()
        .setSource(QuerySource.MANUAL)
        .setStatement(
            new QueryStatement().setLanguage(QueryLanguage.SQL).setValue(TEST_QUERY_STATEMENT))
        .setCreated(new AuditStamp().setActor(actorUrn).setTime(0L))
        .setLastModified(new AuditStamp().setActor(actorUrn).setTime(0L));
  }

  private static Map<String, Aspect> bridgeDocumentAspects(Urn sourceUrn) {
    DocumentInfo documentInfo = new DocumentInfo();
    StringMap properties = new StringMap();
    properties.put(DocumentAuthorizationUtils.BRIDGE_TYPE_PROPERTY, sourceUrn.getEntityType());
    properties.put(DocumentAuthorizationUtils.BRIDGE_SOURCE_ENTITY_PROPERTY, sourceUrn.toString());
    documentInfo.setCustomProperties(properties);
    SubTypes subTypes =
        new SubTypes()
            .setTypeNames(new StringArray(DocumentAuthorizationUtils.BRIDGE_DOCUMENT_SUBTYPE));
    return Map.of(
        DOCUMENT_INFO_ASPECT_NAME,
        new Aspect(documentInfo.data()),
        SUB_TYPES_ASPECT_NAME,
        new Aspect(subTypes.data()));
  }
}
