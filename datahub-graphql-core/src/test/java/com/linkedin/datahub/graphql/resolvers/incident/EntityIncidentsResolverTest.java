package com.linkedin.datahub.graphql.resolvers.incident;

import static com.linkedin.datahub.graphql.resolvers.incident.EntityIncidentsResolver.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.datahub.authentication.Authentication;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.TestUtils;
import com.linkedin.datahub.graphql.generated.CorpUser;
import com.linkedin.datahub.graphql.generated.Dataset;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.generated.EntityIncidentsResult;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.IncidentPriority;
import com.linkedin.datahub.graphql.generated.MLFeature;
import com.linkedin.datahub.graphql.generated.MLFeatureTable;
import com.linkedin.datahub.graphql.generated.MLModel;
import com.linkedin.datahub.graphql.generated.SchemaFieldEntity;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.incident.IncidentAssigneeArray;
import com.linkedin.incident.IncidentInfo;
import com.linkedin.incident.IncidentSource;
import com.linkedin.incident.IncidentSourceType;
import com.linkedin.incident.IncidentStage;
import com.linkedin.incident.IncidentState;
import com.linkedin.incident.IncidentStatus;
import com.linkedin.incident.IncidentType;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.key.IncidentKey;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.search.utils.QueryUtils;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.UnknownDataHandlingModes;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.mockito.Mockito;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

public class EntityIncidentsResolverTest {
  @Test
  public void testGetSuccess() throws Exception {
    Urn datasetUrn = Urn.createFromString("urn:li:dataset:(test,test,test)");
    Dataset parentEntity = new Dataset();
    parentEntity.setUrn(datasetUrn.toString());
    assertIncidentsResolvedForSource(datasetUrn, parentEntity);
  }

  @Test
  public void testGetSuccessMlModelEntity() throws Exception {
    Urn mlModelUrn =
        Urn.createFromString("urn:li:mlModel:(urn:li:dataPlatform:mlflow,test-model,PROD)");
    MLModel parentEntity = new MLModel();
    parentEntity.setUrn(mlModelUrn.toString());
    assertIncidentsResolvedForSource(mlModelUrn, parentEntity);
  }

  @Test
  public void testGetSuccessMlFeatureEntity() throws Exception {
    Urn mlFeatureUrn = Urn.createFromString("urn:li:mlFeature:(test-namespace,test-feature)");
    MLFeature parentEntity = new MLFeature();
    parentEntity.setUrn(mlFeatureUrn.toString());
    assertIncidentsResolvedForSource(mlFeatureUrn, parentEntity);
  }

  @Test
  public void testGetSuccessMlFeatureTableEntity() throws Exception {
    Urn mlFeatureTableUrn =
        Urn.createFromString(
            "urn:li:mlFeatureTable:(urn:li:dataPlatform:feast,test_feature_table)");
    MLFeatureTable parentEntity = new MLFeatureTable();
    parentEntity.setUrn(mlFeatureTableUrn.toString());
    assertIncidentsResolvedForSource(mlFeatureTableUrn, parentEntity);
  }

  @Test
  public void testGetSuccessSchemaFieldEntity() throws Exception {
    Urn schemaFieldUrn =
        Urn.createFromString(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD),test-field)");
    SchemaFieldEntity parentEntity = new SchemaFieldEntity();
    parentEntity.setUrn(schemaFieldUrn.toString());
    assertIncidentsResolvedForSource(schemaFieldUrn, parentEntity);
  }

  @AfterMethod
  public void resetHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testIncidentsOfRetiredTypesAreLeftOut(UnknownDataHandlingModes.Mode mode)
      throws Exception {
    mode.use();
    Urn datasetUrn = Urn.createFromString("urn:li:dataset:(test,test,test)");
    Urn onDataset = Urn.createFromString("urn:li:incident:on-dataset");
    Urn onRetired = Urn.createFromString("urn:li:incident:on-retired");
    Dataset source = new Dataset();
    source.setUrn(datasetUrn.toString());

    EntityClient mockClient = Mockito.mock(EntityClient.class);
    Mockito.when(mockClient.filter(any(), any(), any(), any(), anyInt(), anyInt()))
        .thenReturn(
            new SearchResult()
                .setFrom(0)
                .setPageSize(2)
                .setNumEntities(2)
                .setEntities(
                    new SearchEntityArray(
                        ImmutableList.of(
                            new SearchEntity().setEntity(onRetired),
                            new SearchEntity().setEntity(onDataset)))));
    Mockito.when(mockClient.batchGetV2(any(), any(), any(), any()))
        .thenReturn(
            ImmutableMap.of(
                onDataset,
                incidentOn(onDataset, datasetUrn),
                onRetired,
                incidentOn(onRetired, UrnUtils.getUrn(RetiredNamesForTests.RETIRED_ENTITY_URN))));

    QueryContext context =
        TestUtils.getMockAllowContextWithRetiredNames(RetiredNamesForTests.TOMBSTONE);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgumentOrDefault(Mockito.eq("start"), Mockito.eq(0))).thenReturn(0);
    Mockito.when(mockEnv.getArgumentOrDefault(Mockito.eq("count"), Mockito.eq(20))).thenReturn(10);
    Mockito.when(mockEnv.getContext()).thenReturn(context);
    Mockito.when(mockEnv.getSource()).thenReturn(source);

    EntityIncidentsResult result = new EntityIncidentsResolver(mockClient).get(mockEnv).get();

    assertEquals(
        result.getIncidents().stream()
            .map(com.linkedin.datahub.graphql.generated.Incident::getUrn)
            .toList(),
        List.of(onDataset.toString()));
  }

  private static EntityResponse incidentOn(Urn incidentUrn, Urn entityUrn) {
    Urn userUrn = UrnUtils.getUrn("urn:li:corpuser:test");
    IncidentInfo info =
        new IncidentInfo()
            .setType(IncidentType.OPERATIONAL)
            .setEntities(new UrnArray(ImmutableList.of(entityUrn)))
            .setStatus(
                new IncidentStatus()
                    .setState(IncidentState.ACTIVE)
                    .setLastUpdated(new AuditStamp().setTime(1L).setActor(userUrn)))
            .setCreated(new AuditStamp().setTime(0L).setActor(userUrn));
    Map<String, com.linkedin.entity.EnvelopedAspect> aspects = new HashMap<>();
    aspects.put(
        Constants.INCIDENT_INFO_ASPECT_NAME,
        new com.linkedin.entity.EnvelopedAspect().setValue(new Aspect(info.data())));
    return new EntityResponse()
        .setEntityName(Constants.INCIDENT_ENTITY_NAME)
        .setUrn(incidentUrn)
        .setAspects(new EnvelopedAspectMap(aspects));
  }

  private void assertIncidentsResolvedForSource(Urn entityUrn, Entity source) throws Exception {
    EntityClient mockClient = Mockito.mock(EntityClient.class);

    Urn assertionUrn = Urn.createFromString("urn:li:assertion:test");
    Urn userUrn = Urn.createFromString("urn:li:corpuser:test");
    Urn incidentUrn = Urn.createFromString("urn:li:incident:test-guid");

    Map<String, com.linkedin.entity.EnvelopedAspect> incidentAspects = new HashMap<>();
    incidentAspects.put(
        Constants.INCIDENT_KEY_ASPECT_NAME,
        new com.linkedin.entity.EnvelopedAspect()
            .setValue(new Aspect(new IncidentKey().setId("test-guid").data())));

    IncidentInfo expectedInfo =
        new IncidentInfo()
            .setType(IncidentType.FIELD)
            .setCustomType("Custom Type")
            .setDescription("Description")
            .setPriority(5)
            .setTitle("Title")
            .setEntities(new UrnArray(ImmutableList.of(entityUrn)))
            .setSource(
                new IncidentSource()
                    .setType(IncidentSourceType.ASSERTION_FAILURE)
                    .setSourceUrn(assertionUrn))
            .setStatus(
                new IncidentStatus()
                    .setState(IncidentState.ACTIVE)
                    .setMessage("Message")
                    .setLastUpdated(new AuditStamp().setTime(1L).setActor(userUrn)))
            .setCreated(new AuditStamp().setTime(0L).setActor(userUrn));

    incidentAspects.put(
        Constants.INCIDENT_INFO_ASPECT_NAME,
        new com.linkedin.entity.EnvelopedAspect().setValue(new Aspect(expectedInfo.data())));

    final Map<String, List<String>> criterionMap = new HashMap<>();
    criterionMap.put(
        INCIDENT_ENTITIES_SEARCH_INDEX_FIELD_NAME, ImmutableList.of(entityUrn.toString()));
    Filter expectedFilter = QueryUtils.newListsFilter(criterionMap);

    SortCriterion expectedSort = new SortCriterion();
    expectedSort.setField(CREATED_TIME_SEARCH_INDEX_FIELD_NAME);
    expectedSort.setOrder(SortOrder.DESCENDING);

    Mockito.when(
            mockClient.filter(
                Mockito.any(),
                Mockito.eq(Constants.INCIDENT_ENTITY_NAME),
                Mockito.eq(expectedFilter),
                Mockito.eq(Collections.singletonList(expectedSort)),
                Mockito.eq(0),
                Mockito.eq(10)))
        .thenReturn(
            new SearchResult()
                .setFrom(0)
                .setPageSize(1)
                .setNumEntities(1)
                .setEntities(
                    new SearchEntityArray(
                        ImmutableSet.of(new SearchEntity().setEntity(incidentUrn)))));

    Mockito.when(
            mockClient.batchGetV2(
                any(OperationContext.class),
                Mockito.eq(Constants.INCIDENT_ENTITY_NAME),
                Mockito.eq(ImmutableSet.of(incidentUrn)),
                Mockito.eq(null)))
        .thenReturn(
            ImmutableMap.of(
                incidentUrn,
                new EntityResponse()
                    .setEntityName(Constants.INCIDENT_ENTITY_NAME)
                    .setUrn(incidentUrn)
                    .setAspects(new EnvelopedAspectMap(incidentAspects))));

    EntityIncidentsResolver resolver = new EntityIncidentsResolver(mockClient);

    // Execute resolver
    QueryContext mockContext = Mockito.mock(QueryContext.class);
    Mockito.when(mockContext.getAuthentication()).thenReturn(Mockito.mock(Authentication.class));
    Mockito.when(mockContext.getOperationContext()).thenReturn(mock(OperationContext.class));
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);

    Mockito.when(mockEnv.getArgumentOrDefault(Mockito.eq("start"), Mockito.eq(0))).thenReturn(0);
    Mockito.when(mockEnv.getArgumentOrDefault(Mockito.eq("count"), Mockito.eq(20))).thenReturn(10);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    Mockito.when(mockEnv.getSource()).thenReturn(source);

    EntityIncidentsResult result = resolver.get(mockEnv).get();

    // Assert that GraphQL Incident run event matches expectations
    assertEquals(result.getStart(), 0);
    assertEquals(result.getCount(), 1);
    assertEquals(result.getTotal(), 1);

    com.linkedin.datahub.graphql.generated.Incident incident =
        resolver.get(mockEnv).get().getIncidents().get(0);
    assertEquals(incident.getUrn(), incidentUrn.toString());
    assertEquals(incident.getType(), EntityType.INCIDENT);
    assertEquals(incident.getIncidentType().toString(), expectedInfo.getType().toString());
    assertEquals(incident.getTitle(), expectedInfo.getTitle());
    assertEquals(incident.getDescription(), expectedInfo.getDescription());
    assertEquals(incident.getCustomType(), expectedInfo.getCustomType());
    assertEquals(
        incident.getIncidentStatus().getState().toString(),
        expectedInfo.getStatus().getState().toString());
    assertEquals(incident.getIncidentStatus().getMessage(), expectedInfo.getStatus().getMessage());
    assertEquals(
        incident.getIncidentStatus().getLastUpdated().getTime(),
        expectedInfo.getStatus().getLastUpdated().getTime());
    assertEquals(
        incident.getIncidentStatus().getLastUpdated().getActor(),
        expectedInfo.getStatus().getLastUpdated().getActor().toString());
    assertEquals(
        incident.getSource().getType().toString(), expectedInfo.getSource().getType().toString());
    assertEquals(
        incident.getSource().getSource().getUrn(),
        expectedInfo.getSource().getSourceUrn().toString());
    assertEquals(incident.getCreated().getActor(), expectedInfo.getCreated().getActor().toString());
    assertEquals(incident.getCreated().getTime(), expectedInfo.getCreated().getTime());
  }

  @Test
  public void testGetSuccessAllFilters() throws Exception {
    EntityClient mockClient = Mockito.mock(EntityClient.class);

    Urn assertionUrn = Urn.createFromString("urn:li:assertion:test");
    Urn userUrn = Urn.createFromString("urn:li:corpuser:test");
    Urn datasetUrn = Urn.createFromString("urn:li:dataset:(test,test,test)");
    Urn incidentUrn = Urn.createFromString("urn:li:incident:test-guid");

    Map<String, com.linkedin.entity.EnvelopedAspect> incidentAspects = new HashMap<>();
    incidentAspects.put(
        Constants.INCIDENT_KEY_ASPECT_NAME,
        new com.linkedin.entity.EnvelopedAspect()
            .setValue(new Aspect(new IncidentKey().setId("test-guid").data())));

    IncidentInfo expectedInfo =
        new IncidentInfo()
            .setType(IncidentType.FIELD)
            .setCustomType("Custom Type")
            .setDescription("Description")
            .setPriority(5)
            .setTitle("Title")
            .setEntities(new UrnArray(ImmutableList.of(datasetUrn)))
            .setAssignees(
                new IncidentAssigneeArray(
                    ImmutableList.of(
                        new com.linkedin.incident.IncidentAssignee().setActor(userUrn))))
            .setPriority(0)
            .setSource(
                new IncidentSource()
                    .setType(IncidentSourceType.ASSERTION_FAILURE)
                    .setSourceUrn(assertionUrn))
            .setStatus(
                new IncidentStatus()
                    .setState(IncidentState.ACTIVE)
                    .setStage(IncidentStage.TRIAGE)
                    .setMessage("Message")
                    .setLastUpdated(new AuditStamp().setTime(1L).setActor(userUrn)))
            .setCreated(new AuditStamp().setTime(0L).setActor(userUrn));

    incidentAspects.put(
        Constants.INCIDENT_INFO_ASPECT_NAME,
        new com.linkedin.entity.EnvelopedAspect().setValue(new Aspect(expectedInfo.data())));

    final Map<String, List<String>> criterionMap = new HashMap<>();
    criterionMap.put(
        INCIDENT_ENTITIES_SEARCH_INDEX_FIELD_NAME, ImmutableList.of(datasetUrn.toString()));
    criterionMap.put(
        INCIDENT_ASSIGNEES_SEARCH_INDEX_FIELD_NAME, ImmutableList.of(userUrn.toString()));
    criterionMap.put(INCIDENT_PRIORITY_SEARCH_INDEX_FIELD_NAME, ImmutableList.of("0"));
    criterionMap.put(
        INCIDENT_STAGE_SEARCH_INDEX_FIELD_NAME, ImmutableList.of(IncidentStage.TRIAGE.toString()));
    criterionMap.put(
        INCIDENT_STATE_SEARCH_INDEX_FIELD_NAME, ImmutableList.of(IncidentState.ACTIVE.toString()));

    Filter expectedFilter = QueryUtils.newListsFilter(criterionMap);

    SortCriterion expectedSort = new SortCriterion();
    expectedSort.setField(CREATED_TIME_SEARCH_INDEX_FIELD_NAME);
    expectedSort.setOrder(SortOrder.DESCENDING);

    Mockito.when(
            mockClient.filter(
                Mockito.any(),
                Mockito.eq(Constants.INCIDENT_ENTITY_NAME),
                Mockito.eq(expectedFilter),
                Mockito.eq(Collections.singletonList(expectedSort)),
                Mockito.eq(0),
                Mockito.eq(10)))
        .thenReturn(
            new SearchResult()
                .setFrom(0)
                .setPageSize(1)
                .setNumEntities(1)
                .setEntities(
                    new SearchEntityArray(
                        ImmutableSet.of(new SearchEntity().setEntity(incidentUrn)))));

    Mockito.when(
            mockClient.batchGetV2(
                any(OperationContext.class),
                Mockito.eq(Constants.INCIDENT_ENTITY_NAME),
                Mockito.eq(ImmutableSet.of(incidentUrn)),
                Mockito.eq(null)))
        .thenReturn(
            ImmutableMap.of(
                incidentUrn,
                new EntityResponse()
                    .setEntityName(Constants.INCIDENT_ENTITY_NAME)
                    .setUrn(incidentUrn)
                    .setAspects(new EnvelopedAspectMap(incidentAspects))));

    EntityIncidentsResolver resolver = new EntityIncidentsResolver(mockClient);

    // Execute resolver
    QueryContext mockContext = Mockito.mock(QueryContext.class);
    Mockito.when(mockContext.getAuthentication()).thenReturn(Mockito.mock(Authentication.class));
    Mockito.when(mockContext.getOperationContext()).thenReturn(mock(OperationContext.class));
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);

    Mockito.when(mockEnv.getArgumentOrDefault(Mockito.eq("start"), Mockito.eq(0))).thenReturn(0);
    Mockito.when(mockEnv.getArgumentOrDefault(Mockito.eq("count"), Mockito.eq(20))).thenReturn(10);
    Mockito.when(mockEnv.getArgument(Mockito.eq("state")))
        .thenReturn(IncidentState.ACTIVE.toString());
    Mockito.when(mockEnv.getArgument(Mockito.eq("stage")))
        .thenReturn(IncidentStage.TRIAGE.toString());
    Mockito.when(mockEnv.getArgument(Mockito.eq("assigneeUrns")))
        .thenReturn(ImmutableList.of(userUrn.toString()));
    Mockito.when(mockEnv.getArgument(Mockito.eq("priority")))
        .thenReturn(IncidentPriority.CRITICAL.toString());
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    Dataset parentEntity = new Dataset();
    parentEntity.setUrn(datasetUrn.toString());
    Mockito.when(mockEnv.getSource()).thenReturn(parentEntity);

    EntityIncidentsResult result = resolver.get(mockEnv).get();

    // Assert that GraphQL Incident run event matches expectations
    assertEquals(result.getStart(), 0);
    assertEquals(result.getCount(), 1);
    assertEquals(result.getTotal(), 1);

    com.linkedin.datahub.graphql.generated.Incident incident =
        resolver.get(mockEnv).get().getIncidents().get(0);
    assertEquals(incident.getUrn(), incidentUrn.toString());
    assertEquals(incident.getType(), EntityType.INCIDENT);
    assertEquals(incident.getIncidentType().toString(), expectedInfo.getType().toString());
    assertEquals(incident.getTitle(), expectedInfo.getTitle());
    assertEquals(incident.getDescription(), expectedInfo.getDescription());
    assertEquals(incident.getCustomType(), expectedInfo.getCustomType());
    assertEquals(
        incident.getIncidentStatus().getState().toString(),
        expectedInfo.getStatus().getState().toString());
    assertEquals(
        incident.getIncidentStatus().getStage().toString(),
        expectedInfo.getStatus().getStage().toString());
    assertEquals(incident.getPriority(), IncidentPriority.CRITICAL);
    assertEquals(incident.getAssignees().size(), 1);
    assertEquals(
        ((CorpUser) incident.getAssignees().get(0)).getUrn(),
        expectedInfo.getAssignees().get(0).getActor().toString());
    assertEquals(incident.getIncidentStatus().getMessage(), expectedInfo.getStatus().getMessage());
    assertEquals(
        incident.getIncidentStatus().getLastUpdated().getTime(),
        expectedInfo.getStatus().getLastUpdated().getTime());
    assertEquals(
        incident.getIncidentStatus().getLastUpdated().getActor(),
        expectedInfo.getStatus().getLastUpdated().getActor().toString());
    assertEquals(
        incident.getSource().getType().toString(), expectedInfo.getSource().getType().toString());
    assertEquals(
        incident.getSource().getSource().getUrn(),
        expectedInfo.getSource().getSourceUrn().toString());
    assertEquals(incident.getCreated().getActor(), expectedInfo.getCreated().getActor().toString());
    assertEquals(incident.getCreated().getTime(), expectedInfo.getCreated().getTime());
  }
}
