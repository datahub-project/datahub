package com.linkedin.datahub.graphql.resolvers.ingest.execution;

import static com.linkedin.datahub.graphql.resolvers.ingest.IngestTestUtils.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.testng.Assert.*;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.CreateProbeSourceRequestInput;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.execution.ExecutionRequestInput;
import com.linkedin.ingestion.DataHubIngestionSourceConfig;
import com.linkedin.ingestion.DataHubIngestionSourceInfo;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.config.IngestionConfiguration;
import com.linkedin.metadata.ingestion.IngestionCliVersionMatrixService;
import com.linkedin.metadata.ingestion.NoOpIngestionCliVersionMatrixSource;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import graphql.schema.DataFetchingEnvironment;
import java.util.HashSet;
import java.util.concurrent.CompletableFuture;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.testng.annotations.Test;

public class CreateProbeSourceRequestResolverTest {

  private static final String MYSQL_RECIPE =
      "{\"source\":{\"type\":\"mysql\",\"config\":{\"host_port\":\"h:3306\"}}}";

  private static final String DEFAULT_VERSION = "0.14.0";

  private static final Urn SOURCE_URN = UrnUtils.getUrn("urn:li:dataHubIngestionSource:my-source");

  private static CreateProbeSourceRequestInput input(String params, Integer limit, String version) {
    return new CreateProbeSourceRequestInput(
        MYSQL_RECIPE, "tables", params, limit, version, null, null);
  }

  private static CreateProbeSourceRequestInput forSource(String version) {
    return new CreateProbeSourceRequestInput(
        MYSQL_RECIPE, "tables", null, null, version, SOURCE_URN.toString(), null);
  }

  private static CreateProbeSourceRequestResolver resolver(EntityClient mockClient) {
    final IngestionConfiguration ingestionConfiguration = new IngestionConfiguration();
    ingestionConfiguration.setDefaultCliVersion(DEFAULT_VERSION);
    return new CreateProbeSourceRequestResolver(
        mockClient, ingestionConfiguration, disabledMatrixService());
  }

  private static IngestionCliVersionMatrixService disabledMatrixService() {
    return new IngestionCliVersionMatrixService(
        new NoOpIngestionCliVersionMatrixSource(), null, null);
  }

  @Test
  public void testGetUnauthorized() throws Exception {
    EntityClient mockClient = Mockito.mock(EntityClient.class);

    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    QueryContext mockContext = getMockDenyContext();
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(input(null, 10, null));
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(RuntimeException.class, () -> resolver(mockClient).get(mockEnv).join());
    Mockito.verify(mockClient, Mockito.times(0)).ingestProposal(any(), Mockito.any(), anyBoolean());
  }

  @Test
  public void testCreatesAProbeRequestForTheDefaultExecutor() throws Exception {
    EntityClient mockClient = Mockito.mock(EntityClient.class);
    ExecutionRequestInput captured =
        runAndCapture(mockClient, input("{\"schema\":\"public\"}", 10, null));

    assertEquals(captured.getTask(), "PROBE_SOURCE");
    assertEquals(captured.getExecutorId(), "default");
    assertTrue(captured.getArgs().get("recipe").contains("\"host_port\":\"h:3306\""));
    assertEquals(captured.getArgs().get("command"), "tables");
    assertEquals(captured.getArgs().get("params"), "{\"schema\":\"public\"}");
    assertEquals(captured.getArgs().get("limit"), "10");
  }

  @Test
  public void testLimitIsClamped() throws Exception {
    assertEquals(limitFor(null), "200");
    assertEquals(limitFor(0), "1");
    assertEquals(limitFor(10_000_000), "1000");
  }

  private static String limitFor(Integer requested) throws Exception {
    return runAndCapture(Mockito.mock(EntityClient.class), input(null, requested, null))
        .getArgs()
        .get("limit");
  }

  @Test
  public void testVersionIsResolvedWhenInputLeavesItUnset() throws Exception {
    EntityClient mockClient = Mockito.mock(EntityClient.class);

    ExecutionRequestInput captured = runAndCapture(mockClient, input(null, null, null));

    assertEquals(captured.getArgs().get("version"), DEFAULT_VERSION);
    assertNotNull(captured.getCliVersionAudit());
  }

  @Test
  public void testASourceReferenceSuppliesTheSourcesEnvironment() throws Exception {
    EntityClient mockClient = Mockito.mock(EntityClient.class);
    mockSource(mockClient, sourceInfo("0.8.44", "remote-pool"));

    ExecutionRequestInput captured = runAndCapture(mockClient, forSource(null));

    assertEquals(captured.getArgs().get("version"), "0.8.44");
    assertEquals(captured.getArgs().get("extra_pip_requirements"), "[\"sqlparse==0.4.3\"]");
    assertEquals(captured.getArgs().get("extra_pip_plugins"), "[\"mysql\"]");
    assertEquals(captured.getArgs().get("extra_env_vars"), "{\"MY_VAR\":\"v\"}");
    assertEquals(captured.getExecutorId(), "remote-pool");
    assertTrue(captured.getArgs().get("recipe").contains("\"host_port\":\"h:3306\""));
    // A probe is not a run of the source, so it must not appear in the source's run history.
    assertFalse(captured.getSource().hasIngestionSource());
  }

  @Test
  public void testOnlyEnvironmentExtraArgsAreTakenFromTheSource() throws Exception {
    EntityClient mockClient = Mockito.mock(EntityClient.class);
    DataHubIngestionSourceInfo info = sourceInfo("0.8.44", null);
    info.getConfig()
        .getExtraArgs()
        .putAll(ImmutableMap.of("extra_args", "[\"--debug\"]", "limit", "5", "recipe", "{}"));
    mockSource(mockClient, info);

    ExecutionRequestInput captured = runAndCapture(mockClient, forSource(null));

    assertFalse(captured.getArgs().containsKey("extra_args"));
    assertEquals(captured.getArgs().get("limit"), "200");
    assertTrue(captured.getArgs().get("recipe").contains("\"host_port\":\"h:3306\""));
    assertEquals(captured.getExecutorId(), "default");
  }

  @Test
  public void testAnExplicitVersionWinsUnlessBlank() throws Exception {
    EntityClient mockClient = Mockito.mock(EntityClient.class);
    mockSource(mockClient, sourceInfo("0.8.44", null));

    ExecutionRequestInput captured = runAndCapture(mockClient, forSource("1.2.0"));

    assertEquals(captured.getArgs().get("version"), "1.2.0");
    assertEquals(
        runAndCapture(mockClientWithSource(), forSource(" ")).getArgs().get("version"), "0.8.44");
  }

  @Test
  public void testAnExplicitExecutorWinsUnlessBlank() throws Exception {
    assertEquals(executorFor("my-executor", null), "my-executor");
    assertEquals(executorFor("  ", null), "default");
    assertEquals(executorFor("my-executor", SOURCE_URN.toString()), "my-executor");
    assertEquals(executorFor("", SOURCE_URN.toString()), "remote-pool");
  }

  private static EntityClient mockClientWithSource() throws Exception {
    EntityClient mockClient = Mockito.mock(EntityClient.class);
    mockSource(mockClient, sourceInfo("0.8.44", "remote-pool"));
    return mockClient;
  }

  private static String executorFor(String executorId, String sourceUrn) throws Exception {
    EntityClient mockClient = Mockito.mock(EntityClient.class);
    mockSource(mockClient, sourceInfo("0.8.44", "remote-pool"));
    return runAndCapture(
            mockClient,
            new CreateProbeSourceRequestInput(
                MYSQL_RECIPE, "tables", null, null, null, sourceUrn, executorId))
        .getExecutorId();
  }

  @Test
  public void testAMissingSourceIsAnError() throws Exception {
    EntityClient mockClient = Mockito.mock(EntityClient.class);
    Mockito.when(mockClient.batchGetV2(any(), any(), any(), any())).thenReturn(ImmutableMap.of());

    assertThrows(
        RuntimeException.class,
        () -> run(mockClient, forSource(null), getMockAllowContext()).join());
    Mockito.verify(mockClient, Mockito.times(0)).ingestProposal(any(), Mockito.any(), anyBoolean());
  }

  private static DataHubIngestionSourceInfo sourceInfo(String version, String executorId) {
    DataHubIngestionSourceConfig config =
        new DataHubIngestionSourceConfig()
            .setRecipe("{\"source\":{\"type\":\"mysql\",\"config\":{}}}")
            .setVersion(version)
            .setExtraArgs(
                new StringMap(
                    ImmutableMap.of(
                        "extra_pip_requirements", "[\"sqlparse==0.4.3\"]",
                        "extra_pip_plugins", "[\"mysql\"]",
                        "extra_env_vars", "{\"MY_VAR\":\"v\"}")));
    if (executorId != null) {
      config.setExecutorId(executorId);
    }
    return new DataHubIngestionSourceInfo().setName("My source").setType("mysql").setConfig(config);
  }

  private static void mockSource(EntityClient mockClient, DataHubIngestionSourceInfo info)
      throws Exception {
    Mockito.when(
            mockClient.batchGetV2(
                any(),
                Mockito.eq(Constants.INGESTION_SOURCE_ENTITY_NAME),
                Mockito.eq(new HashSet<>(ImmutableSet.of(SOURCE_URN))),
                Mockito.eq(ImmutableSet.of(Constants.INGESTION_INFO_ASPECT_NAME))))
        .thenReturn(
            ImmutableMap.of(
                SOURCE_URN,
                new EntityResponse()
                    .setEntityName(Constants.INGESTION_SOURCE_ENTITY_NAME)
                    .setUrn(SOURCE_URN)
                    .setAspects(
                        new EnvelopedAspectMap(
                            ImmutableMap.of(
                                Constants.INGESTION_INFO_ASPECT_NAME,
                                new EnvelopedAspect().setValue(new Aspect(info.data())))))));
  }

  private static CompletableFuture<String> run(
      EntityClient mockClient, CreateProbeSourceRequestInput in, QueryContext context)
      throws Exception {
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(in);
    Mockito.when(mockEnv.getContext()).thenReturn(context);
    return resolver(mockClient).get(mockEnv);
  }

  private static ExecutionRequestInput runAndCapture(
      EntityClient mockClient, CreateProbeSourceRequestInput in) throws Exception {
    run(mockClient, in, getMockAllowContext()).get();

    ArgumentCaptor<MetadataChangeProposal> proposalCaptor =
        ArgumentCaptor.forClass(MetadataChangeProposal.class);
    Mockito.verify(mockClient).ingestProposal(any(), proposalCaptor.capture(), Mockito.eq(false));

    MetadataChangeProposal proposal = proposalCaptor.getValue();
    assertEquals(proposal.getEntityType(), Constants.EXECUTION_REQUEST_ENTITY_NAME);
    assertEquals(proposal.getAspectName(), Constants.EXECUTION_REQUEST_INPUT_ASPECT_NAME);

    return GenericRecordUtils.deserializeAspect(
        proposal.getAspect().getValue(),
        proposal.getAspect().getContentType(),
        ExecutionRequestInput.class);
  }
}
