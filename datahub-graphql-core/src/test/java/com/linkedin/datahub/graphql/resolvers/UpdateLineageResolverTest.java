package com.linkedin.datahub.graphql.resolvers;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static com.linkedin.datahub.graphql.TestUtils.getMockDenyContext;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.generated.LineageEdge;
import com.linkedin.datahub.graphql.generated.UpdateLineageInput;
import com.linkedin.datahub.graphql.resolvers.lineage.UpdateLineageResolver;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.service.LineageService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.ml.metadata.MLModelProperties;
import com.linkedin.mxe.MetadataChangeProposal;
import graphql.schema.DataFetchingEnvironment;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletionException;
import org.joda.time.DateTimeUtils;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class UpdateLineageResolverTest {

  private static EntityService _mockService = Mockito.mock(EntityService.class);
  private static LineageService _lineageService;
  private static DataFetchingEnvironment _mockEnv;
  private static final String DATASET_URN_1 =
      "urn:li:dataset:(urn:li:dataPlatform:bigquery,test1,DEV)";
  private static final String DATASET_URN_2 =
      "urn:li:dataset:(urn:li:dataPlatform:bigquery,test2,DEV)";
  private static final String DATASET_URN_3 =
      "urn:li:dataset:(urn:li:dataPlatform:bigquery,test3,DEV)";
  private static final String DATASET_URN_4 =
      "urn:li:dataset:(urn:li:dataPlatform:bigquery,test4,DEV)";
  private static final String CHART_URN = "urn:li:chart:(looker,baz)";
  private static final String DASHBOARD_URN = "urn:li:dashboard:(airflow,id)";
  private static final String DATAJOB_URN_1 =
      "urn:li:dataJob:(urn:li:dataFlow:(airflow,test,prod),test1)";
  private static final String DATAJOB_URN_2 =
      "urn:li:dataJob:(urn:li:dataFlow:(airflow,test,prod),test2)";
  private static final String ML_MODEL_URN =
      "urn:li:mlModel:(urn:li:dataPlatform:sagemaker,model1,PROD)";
  private static final String ML_MODEL_GROUP_URN =
      "urn:li:mlModelGroup:(urn:li:dataPlatform:sagemaker,modelGroup1,PROD)";
  private static final String DATA_PROCESS_INSTANCE_URN = "urn:li:dataProcessInstance:abc123";
  private static final String METRIC_URN =
      "urn:li:metric:(urn:li:dataPlatform:looker,kpi.revenue,PROD)";
  private static final String DATA_PRODUCT_URN = "urn:li:dataProduct:test";
  private static final String DATAFLOW_URN_1 = "urn:li:dataFlow:(airflow,test,prod)";
  private static final String REPOSITORY_URN_1 = "urn:li:repository:github.acme/repo1";

  @BeforeMethod
  public void setupTest() {
    DateTimeUtils.setCurrentMillisFixed(123L);
    _mockService = Mockito.mock(EntityService.class);
    _lineageService = Mockito.mock(LineageService.class);
    _mockEnv = Mockito.mock(DataFetchingEnvironment.class);
  }

  // Adds upstream for dataset1 to dataset2 and removes edge to dataset3
  @Test
  public void testUpdateDatasetLineage() throws Exception {
    List<LineageEdge> edgesToAdd =
        Arrays.asList(
            createLineageEdge(DATASET_URN_1, DATASET_URN_2),
            createLineageEdge(DATASET_URN_3, DATASET_URN_4));
    List<LineageEdge> edgesToRemove =
        Arrays.asList(createLineageEdge(DATASET_URN_1, DATASET_URN_3));
    mockInputAndContext(edgesToAdd, edgesToRemove);
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(args -> args.getArgument(1));

    assertTrue(resolver.get(_mockEnv).get());
  }

  @Test
  public void testFailUpdateWithMissingDownstream() throws Exception {
    List<LineageEdge> edgesToAdd =
        Collections.singletonList(createLineageEdge(DATASET_URN_1, DATASET_URN_2));
    mockInputAndContext(edgesToAdd, new ArrayList<>());
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(args -> Set.of());

    assertThrows(CompletionException.class, () -> resolver.get(_mockEnv).join());
  }

  // Adds upstream for chart1 to dataset2 and removes edge to dataset1
  @Test
  public void testUpdateChartLineage() throws Exception {
    List<LineageEdge> edgesToAdd = Arrays.asList(createLineageEdge(CHART_URN, DATASET_URN_2));
    List<LineageEdge> edgesToRemove = Arrays.asList(createLineageEdge(CHART_URN, DATASET_URN_1));
    mockInputAndContext(edgesToAdd, edgesToRemove);
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(args -> args.getArgument(1));

    assertTrue(resolver.get(_mockEnv).get());
  }

  // Adds upstream for dashboard to dataset2 and chart1 and removes edge to dataset1
  @Test
  public void testUpdateDashboardLineage() throws Exception {
    List<LineageEdge> edgesToAdd =
        Arrays.asList(
            createLineageEdge(DASHBOARD_URN, DATASET_URN_2),
            createLineageEdge(DASHBOARD_URN, CHART_URN));
    List<LineageEdge> edgesToRemove =
        Arrays.asList(createLineageEdge(DASHBOARD_URN, DATASET_URN_1));
    mockInputAndContext(edgesToAdd, edgesToRemove);
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(args -> args.getArgument(1));

    assertTrue(resolver.get(_mockEnv).get());
  }

  // Adds upstream datajob and dataset and one downstream dataset
  @Test
  public void testUpdateDataJobLineage() throws Exception {
    List<LineageEdge> edgesToAdd =
        Arrays.asList(
            createLineageEdge(DATAJOB_URN_1, DATASET_URN_2),
            createLineageEdge(DATAJOB_URN_1, DATAJOB_URN_2),
            createLineageEdge(DATASET_URN_3, DATAJOB_URN_1));
    List<LineageEdge> edgesToRemove =
        Arrays.asList(createLineageEdge(DATAJOB_URN_1, DATASET_URN_1));
    mockInputAndContext(edgesToAdd, edgesToRemove);
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(args -> args.getArgument(1));

    assertTrue(resolver.get(_mockEnv).get());
  }

  // Adds a repository upstream to a dataJob -- the resolver should still dispatch to
  // updateDataJobUpstreamLineage (the entity-type split happens inside LineageService, not here).
  @Test
  public void testUpdateDataJobLineageWithRepositoryUpstream() throws Exception {
    List<LineageEdge> edgesToAdd =
        Collections.singletonList(createLineageEdge(DATAJOB_URN_1, REPOSITORY_URN_1));
    mockInputAndContext(edgesToAdd, new ArrayList<>());
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(args -> args.getArgument(1));

    assertTrue(resolver.get(_mockEnv).get());

    Mockito.verify(_lineageService)
        .updateDataJobUpstreamLineage(
            any(),
            eq(com.linkedin.common.urn.UrnUtils.getUrn(DATAJOB_URN_1)),
            eq(
                Collections.singletonList(
                    com.linkedin.common.urn.UrnUtils.getUrn(REPOSITORY_URN_1))),
            eq(Collections.emptyList()),
            any());
  }

  // A dataFlow has no dataset-shaped lineage -- only a repository upstream, dispatched to
  // updateDataFlowUpstreamLineage, the new resolver case.
  @Test
  public void testUpdateDataFlowLineage() throws Exception {
    List<LineageEdge> edgesToAdd =
        Collections.singletonList(createLineageEdge(DATAFLOW_URN_1, REPOSITORY_URN_1));
    mockInputAndContext(edgesToAdd, new ArrayList<>());
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(args -> args.getArgument(1));

    assertTrue(resolver.get(_mockEnv).get());

    Mockito.verify(_lineageService)
        .updateDataFlowUpstreamLineage(
            any(),
            eq(com.linkedin.common.urn.UrnUtils.getUrn(DATAFLOW_URN_1)),
            eq(
                Collections.singletonList(
                    com.linkedin.common.urn.UrnUtils.getUrn(REPOSITORY_URN_1))),
            eq(Collections.emptyList()),
            any());
  }

  // Removing the edge to a hard-deleted repository must succeed: the removal is committed on the
  // dataFlow, and a missing upstream that is only being removed has nothing left to update.
  @Test
  public void testRemoveEdgeToDeletedRepositorySucceeds() throws Exception {
    List<LineageEdge> edgesToRemove =
        Collections.singletonList(createLineageEdge(DATAFLOW_URN_1, REPOSITORY_URN_1));
    mockInputAndContext(new ArrayList<>(), edgesToRemove);
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    // The dataFlow exists; the repository has been hard-deleted.
    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(
            args ->
                ((Collection<com.linkedin.common.urn.Urn>) args.getArgument(1))
                    .stream()
                        .filter(urn -> !urn.toString().equals(REPOSITORY_URN_1))
                        .collect(java.util.stream.Collectors.toSet()));

    assertTrue(resolver.get(_mockEnv).get());

    Mockito.verify(_lineageService)
        .updateDataFlowUpstreamLineage(
            any(),
            eq(com.linkedin.common.urn.UrnUtils.getUrn(DATAFLOW_URN_1)),
            eq(Collections.emptyList()),
            eq(
                Collections.singletonList(
                    com.linkedin.common.urn.UrnUtils.getUrn(REPOSITORY_URN_1))),
            any());
  }

  @Test
  public void testUpdateMlModelLineage() throws Exception {
    List<LineageEdge> edgesToAdd =
        Arrays.asList(
            createLineageEdge(ML_MODEL_URN, DATAJOB_URN_1),
            createLineageEdge(DATAJOB_URN_2, ML_MODEL_URN));
    List<LineageEdge> edgesToRemove =
        Arrays.asList(createLineageEdge(ML_MODEL_URN, DATA_PROCESS_INSTANCE_URN));
    mockInputAndContext(edgesToAdd, edgesToRemove);
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(args -> args.getArgument(1));

    assertTrue(resolver.get(_mockEnv).get());
  }

  @Test
  public void testUpdateMlModelGroupLineage() throws Exception {
    List<LineageEdge> edgesToAdd =
        Arrays.asList(
            createLineageEdge(ML_MODEL_GROUP_URN, DATAJOB_URN_1),
            createLineageEdge(DATA_PROCESS_INSTANCE_URN, ML_MODEL_GROUP_URN));
    List<LineageEdge> edgesToRemove = Collections.emptyList();
    mockInputAndContext(edgesToAdd, edgesToRemove);
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(args -> args.getArgument(1));

    assertTrue(resolver.get(_mockEnv).get());
    Mockito.verify(_lineageService)
        .updateMlModelGroupLineage(
            any(),
            eq(urn(ML_MODEL_GROUP_URN)),
            eq(Arrays.asList(urn(DATAJOB_URN_1))),
            eq(Collections.emptyList()),
            eq(Arrays.asList(urn(DATA_PROCESS_INSTANCE_URN))),
            eq(Collections.emptyList()),
            any());
    Mockito.verify(_lineageService, Mockito.never())
        .updateMlModelLineage(any(), any(), any(), any(), any(), any(), any());
  }

  // DataJob -> ML model edges in both directions, through a real LineageService: both are
  // written on the model only, in one write, and the dataJob's dataJobInputOutput is left alone.
  @Test
  public void testDataJobAndMlModelEdgesWriteOnlyTheModel() throws Exception {
    SystemEntityClient entityClient = Mockito.mock(SystemEntityClient.class);
    Mockito.when(entityClient.exists(any(), any(Urn.class))).thenReturn(true);
    List<LineageEdge> edgesToAdd =
        Arrays.asList(
            createLineageEdge(ML_MODEL_URN, DATAJOB_URN_1),
            createLineageEdge(DATAJOB_URN_2, ML_MODEL_URN));
    mockInputAndContext(edgesToAdd, new ArrayList<>());
    UpdateLineageResolver resolver =
        new UpdateLineageResolver(_mockService, new LineageService(entityClient));

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(args -> args.getArgument(1));

    assertTrue(resolver.get(_mockEnv).get());
    ArgumentCaptor<MetadataChangeProposal> proposals =
        ArgumentCaptor.forClass(MetadataChangeProposal.class);
    Mockito.verify(entityClient).ingestProposal(any(), proposals.capture(), eq(false));
    MetadataChangeProposal proposal = proposals.getValue();
    assertEquals(proposal.getEntityUrn(), urn(ML_MODEL_URN));
    assertEquals(proposal.getAspectName(), Constants.ML_MODEL_PROPERTIES_ASPECT_NAME);
    MLModelProperties properties =
        GenericRecordUtils.deserializeAspect(
            proposal.getAspect().getValue(),
            proposal.getAspect().getContentType(),
            MLModelProperties.class);
    assertEquals(properties.getTrainingJobEdges().get(0).getDestinationUrn(), urn(DATAJOB_URN_1));
    assertEquals(properties.getDownstreamJobEdges().get(0).getDestinationUrn(), urn(DATAJOB_URN_2));
  }

  // The model -> job edge is stored on the model, so it can be removed after the job is
  // hard-deleted.
  @Test
  public void testRemoveModelEdgeToDeletedJobSucceeds() throws Exception {
    List<LineageEdge> edgesToRemove =
        Arrays.asList(
            createLineageEdge(DATAJOB_URN_1, ML_MODEL_URN),
            createLineageEdge(DATA_PROCESS_INSTANCE_URN, ML_MODEL_URN));
    mockInputAndContext(new ArrayList<>(), edgesToRemove);
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(
            args ->
                ((Collection<Urn>) args.getArgument(1))
                    .stream()
                        .filter(urn -> urn.toString().equals(ML_MODEL_URN))
                        .collect(java.util.stream.Collectors.toSet()));

    assertTrue(resolver.get(_mockEnv).get());
    Mockito.verify(_lineageService)
        .updateMlModelLineage(
            any(),
            eq(urn(ML_MODEL_URN)),
            eq(Collections.emptyList()),
            eq(Collections.emptyList()),
            eq(Collections.emptyList()),
            eq(Arrays.asList(urn(DATAJOB_URN_1), urn(DATA_PROCESS_INSTANCE_URN))),
            any());
    Mockito.verify(_lineageService, Mockito.never())
        .updateDataJobUpstreamLineage(any(), any(), any(), any(), any());
  }

  // The job -> model edge is stored only on the model, so removing it after the model is
  // hard-deleted has nothing to write.
  @Test
  public void testRemoveJobEdgeToDeletedModelSucceeds() throws Exception {
    List<LineageEdge> edgesToRemove =
        Arrays.asList(
            createLineageEdge(ML_MODEL_URN, DATAJOB_URN_1),
            createLineageEdge(ML_MODEL_GROUP_URN, DATA_PROCESS_INSTANCE_URN));
    mockInputAndContext(new ArrayList<>(), edgesToRemove);
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(
            args ->
                ((Collection<Urn>) args.getArgument(1))
                    .stream()
                        .filter(urn -> !urn.toString().startsWith("urn:li:mlModel"))
                        .collect(java.util.stream.Collectors.toSet()));

    assertTrue(resolver.get(_mockEnv).get());
    Mockito.verifyNoInteractions(_lineageService);
  }

  // A deleted job still can't be written to when one of its non-model edges changes.
  @Test
  public void testDeletedJobWithDatasetEdgeFails() throws Exception {
    List<LineageEdge> edgesToRemove =
        Arrays.asList(
            createLineageEdge(DATAJOB_URN_1, ML_MODEL_URN),
            createLineageEdge(DATAJOB_URN_1, DATASET_URN_1));
    mockInputAndContext(new ArrayList<>(), edgesToRemove);
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(
            args ->
                ((Collection<Urn>) args.getArgument(1))
                    .stream()
                        .filter(urn -> !urn.toString().equals(DATAJOB_URN_1))
                        .collect(java.util.stream.Collectors.toSet()));

    assertThrows(CompletionException.class, () -> resolver.get(_mockEnv).join());
    Mockito.verifyNoInteractions(_lineageService);
  }

  @Test
  public void testUnsupportedMlModelEdgeFailsBeforeAnyWrite() throws Exception {
    List<LineageEdge> edgesToAdd =
        Arrays.asList(
            createLineageEdge(DATASET_URN_1, DATASET_URN_2),
            createLineageEdge(ML_MODEL_URN, DATASET_URN_3));
    mockInputAndContext(edgesToAdd, new ArrayList<>());
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    assertThrows(IllegalArgumentException.class, () -> resolver.get(_mockEnv));
    Mockito.verifyNoInteractions(_lineageService);
  }

  @Test
  public void testDataProcessInstanceWithoutModelFailsBeforeAnyWrite() throws Exception {
    List<LineageEdge> edgesToAdd =
        Arrays.asList(
            createLineageEdge(DATASET_URN_1, DATASET_URN_2),
            createLineageEdge(DATASET_URN_3, DATA_PROCESS_INSTANCE_URN));
    mockInputAndContext(edgesToAdd, new ArrayList<>());
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    assertThrows(IllegalArgumentException.class, () -> resolver.get(_mockEnv));
    Mockito.verifyNoInteractions(_lineageService);
  }

  @Test
  public void testMissingUpstreamFailsBeforeAnyWrite() throws Exception {
    List<LineageEdge> edgesToAdd =
        Arrays.asList(
            createLineageEdge(DATASET_URN_1, DATASET_URN_2),
            createLineageEdge(ML_MODEL_URN, DATAJOB_URN_1));
    mockInputAndContext(edgesToAdd, new ArrayList<>());
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(
            args ->
                ((Collection<Urn>) args.getArgument(1))
                    .stream()
                        .filter(urn -> !urn.toString().equals(DATAJOB_URN_1))
                        .collect(java.util.stream.Collectors.toSet()));

    assertThrows(CompletionException.class, () -> resolver.get(_mockEnv).join());
    Mockito.verifyNoInteractions(_lineageService);
  }

  @Test
  public void testFailUpdateLineageNoPermissions() throws Exception {
    List<LineageEdge> edgesToAdd =
        Arrays.asList(
            createLineageEdge(DATASET_URN_1, DATASET_URN_2),
            createLineageEdge(DATASET_URN_3, DATASET_URN_4));
    List<LineageEdge> edgesToRemove =
        Arrays.asList(createLineageEdge(DATASET_URN_1, DATASET_URN_3));

    QueryContext mockContext = getMockDenyContext();
    UpdateLineageInput input = new UpdateLineageInput(edgesToAdd, edgesToRemove);
    Mockito.when(_mockEnv.getArgument(eq("input"))).thenReturn(input);
    Mockito.when(_mockEnv.getContext()).thenReturn(mockContext);

    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(args -> args.getArgument(1));

    assertThrows(AuthorizationException.class, () -> resolver.get(_mockEnv).join());
  }

  @Test
  public void testUpdateChartWithMetricUpstream() throws Exception {
    List<LineageEdge> edgesToAdd =
        Collections.singletonList(createLineageEdge(CHART_URN, METRIC_URN));
    mockInputAndContext(edgesToAdd, new ArrayList<>());
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(args -> args.getArgument(1));

    assertTrue(resolver.get(_mockEnv).get());
    Mockito.verify(_lineageService)
        .updateChartLineage(
            any(),
            eq(urn(CHART_URN)),
            eq(Collections.singletonList(urn(METRIC_URN))),
            eq(Collections.emptyList()),
            any());
    Mockito.verify(_lineageService, Mockito.never())
        .updateUpstreamMetricsLineage(any(), any(), any(), any(), any());
  }

  @Test
  public void testUpdateDashboardWithMetricUpstream() throws Exception {
    List<LineageEdge> edgesToAdd =
        Collections.singletonList(createLineageEdge(DASHBOARD_URN, METRIC_URN));
    mockInputAndContext(edgesToAdd, new ArrayList<>());
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(args -> args.getArgument(1));

    assertTrue(resolver.get(_mockEnv).get());
    Mockito.verify(_lineageService)
        .updateDashboardLineage(
            any(),
            eq(urn(DASHBOARD_URN)),
            eq(Collections.singletonList(urn(METRIC_URN))),
            eq(Collections.emptyList()),
            any());
    Mockito.verify(_lineageService, Mockito.never())
        .updateUpstreamMetricsLineage(any(), any(), any(), any(), any());
  }

  @Test
  public void testUpdateDatasetWithMetricUpstream() throws Exception {
    List<LineageEdge> edgesToAdd =
        Collections.singletonList(createLineageEdge(DATASET_URN_1, METRIC_URN));
    mockInputAndContext(edgesToAdd, new ArrayList<>());
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(args -> args.getArgument(1));

    assertTrue(resolver.get(_mockEnv).get());
    Mockito.verify(_lineageService)
        .updateDatasetLineage(
            any(),
            eq(urn(DATASET_URN_1)),
            eq(Collections.singletonList(urn(METRIC_URN))),
            eq(Collections.emptyList()),
            any());
    Mockito.verify(_lineageService, Mockito.never())
        .updateUpstreamMetricsLineage(any(), any(), any(), any(), any());
  }

  @Test
  public void testUpdateChartWithMixedMetricAndDatasetUpstreams() throws Exception {
    List<LineageEdge> edgesToAdd =
        Arrays.asList(
            createLineageEdge(CHART_URN, METRIC_URN), createLineageEdge(CHART_URN, DATASET_URN_2));
    List<LineageEdge> edgesToRemove =
        Collections.singletonList(createLineageEdge(CHART_URN, DATASET_URN_1));
    mockInputAndContext(edgesToAdd, edgesToRemove);
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(args -> args.getArgument(1));

    assertTrue(resolver.get(_mockEnv).get());
    Mockito.verify(_lineageService)
        .updateChartLineage(
            any(),
            eq(urn(CHART_URN)),
            eq(Arrays.asList(urn(METRIC_URN), urn(DATASET_URN_2))),
            eq(Collections.singletonList(urn(DATASET_URN_1))),
            any());
    Mockito.verify(_lineageService, Mockito.never())
        .updateUpstreamMetricsLineage(any(), any(), any(), any(), any());
  }

  @Test
  public void testFailClosedUnsupportedDownstreamType() throws Exception {
    List<LineageEdge> edgesToAdd =
        Collections.singletonList(createLineageEdge(DATA_PRODUCT_URN, DATASET_URN_1));
    mockInputAndContext(edgesToAdd, new ArrayList<>());
    UpdateLineageResolver resolver = new UpdateLineageResolver(_mockService, _lineageService);

    Mockito.when(_mockService.exists(any(), any(Collection.class), eq(true)))
        .thenAnswer(args -> args.getArgument(1));

    assertThrows(CompletionException.class, () -> resolver.get(_mockEnv).join());
    Mockito.verify(_lineageService, Mockito.never())
        .updateDatasetLineage(any(), any(), any(), any(), any());
  }

  private static Urn urn(String urn) {
    return UrnUtils.getUrn(urn);
  }

  private void mockInputAndContext(List<LineageEdge> edgesToAdd, List<LineageEdge> edgesToRemove) {
    QueryContext mockContext = getMockAllowContext();
    UpdateLineageInput input = new UpdateLineageInput(edgesToAdd, edgesToRemove);
    Mockito.when(_mockEnv.getArgument(eq("input"))).thenReturn(input);
    Mockito.when(_mockEnv.getContext()).thenReturn(mockContext);
  }

  private LineageEdge createLineageEdge(String downstreamUrn, String upstreamUrn) {
    LineageEdge lineageEdge = new LineageEdge();
    lineageEdge.setDownstreamUrn(downstreamUrn);
    lineageEdge.setUpstreamUrn(upstreamUrn);
    return lineageEdge;
  }
}
