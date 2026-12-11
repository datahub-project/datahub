package com.linkedin.datahub.graphql.resolvers.datacontract;

import static com.linkedin.datahub.graphql.resolvers.datacontract.DataContractUtils.*;
import static org.mockito.ArgumentMatchers.nullable;
import static org.testng.Assert.*;

import com.datahub.authentication.Authentication;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.EntityRelationship;
import com.linkedin.common.EntityRelationshipArray;
import com.linkedin.common.EntityRelationships;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datacontract.DataContractProperties;
import com.linkedin.datacontract.DataContractState;
import com.linkedin.datacontract.DataContractStatus;
import com.linkedin.datacontract.DataQualityContract;
import com.linkedin.datacontract.DataQualityContractArray;
import com.linkedin.datacontract.FreshnessContract;
import com.linkedin.datacontract.FreshnessContractArray;
import com.linkedin.datacontract.SchemaContract;
import com.linkedin.datacontract.SchemaContractArray;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.DataContract;
import com.linkedin.datahub.graphql.generated.Dataset;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.graph.GraphClient;
import com.linkedin.metadata.key.DataContractKey;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.mockito.Mockito;
import org.testng.annotations.Test;

public class EntityDataContractResolverTest {

  private static final Urn TEST_DATASET_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:snowflake,test,PROD)");
  private static final Urn TEST_DATA_CONTRACT_URN = UrnUtils.getUrn("urn:li:dataContract:test");
  private static final Urn TEST_QUALITY_ASSERTION_URN = UrnUtils.getUrn("urn:li:assertion:quality");
  private static final Urn TEST_FRESHNESS_ASSERTION_URN =
      UrnUtils.getUrn("urn:li:assertion:freshness");
  private static final Urn TEST_SCHEMA_ASSERTION_URN = UrnUtils.getUrn("urn:li:assertion:schema");
  // Named so the one under test sorts first: contracts are picked in urn order.
  private static final Urn DANGLING_CONTRACT_URN =
      UrnUtils.getUrn("urn:li:dataContract:a-dangling");
  private static final Urn REMOVED_CONTRACT_URN = UrnUtils.getUrn("urn:li:dataContract:a-removed");
  private static final Urn LIVE_CONTRACT_URN = UrnUtils.getUrn("urn:li:dataContract:b-live");
  private static final Urn OTHER_CONTRACT_URN = UrnUtils.getUrn("urn:li:dataContract:c-other");
  private static final Urn DRAFT_STAGE = UrnUtils.getUrn("urn:li:lifecycleStageType:DRAFT");

  @Test
  public void testGetSuccessOneContract() throws Exception {
    GraphClient mockGraphClient = Mockito.mock(GraphClient.class);
    EntityClient mockClient = Mockito.mock(EntityClient.class);

    Mockito.when(
            mockGraphClient.getRelatedEntities(
                Mockito.eq(TEST_DATASET_URN.toString()),
                Mockito.eq(ImmutableSet.of(CONTRACT_FOR_RELATIONSHIP)),
                Mockito.eq(RelationshipDirection.INCOMING),
                Mockito.eq(0),
                Mockito.eq(CONTRACT_PAGE_SIZE),
                Mockito.anyString()))
        .thenReturn(
            new EntityRelationships()
                .setTotal(1)
                .setCount(1)
                .setStart(0)
                .setRelationships(
                    new EntityRelationshipArray(
                        ImmutableList.of(
                            new EntityRelationship()
                                .setType(CONTRACT_FOR_RELATIONSHIP)
                                .setEntity(TEST_DATA_CONTRACT_URN)
                                .setCreated(
                                    new AuditStamp()
                                        .setActor(UrnUtils.getUrn("urn:li:corpuser:test"))
                                        .setTime(0L))))));

    Map<String, EnvelopedAspect> dataContractAspects = new HashMap<>();

    // 1. Key Aspect
    dataContractAspects.put(
        Constants.DATA_CONTRACT_KEY_ASPECT_NAME,
        new com.linkedin.entity.EnvelopedAspect()
            .setValue(new Aspect(new DataContractKey().setId("test").data())));

    // 2. Properties Aspect.
    DataContractProperties expectedProperties =
        new DataContractProperties()
            .setEntity(TEST_DATASET_URN)
            .setDataQuality(
                new DataQualityContractArray(
                    ImmutableList.of(
                        new DataQualityContract().setAssertion(TEST_QUALITY_ASSERTION_URN))))
            .setFreshness(
                new FreshnessContractArray(
                    ImmutableList.of(
                        new FreshnessContract().setAssertion(TEST_FRESHNESS_ASSERTION_URN))))
            .setSchema(
                new SchemaContractArray(
                    ImmutableList.of(
                        new SchemaContract().setAssertion(TEST_SCHEMA_ASSERTION_URN))));

    dataContractAspects.put(
        Constants.DATA_CONTRACT_PROPERTIES_ASPECT_NAME,
        new com.linkedin.entity.EnvelopedAspect().setValue(new Aspect(expectedProperties.data())));

    // 3. Status Aspect
    DataContractStatus expectedStatus = new DataContractStatus().setState(DataContractState.ACTIVE);

    dataContractAspects.put(
        Constants.DATA_CONTRACT_STATUS_ASPECT_NAME,
        new com.linkedin.entity.EnvelopedAspect().setValue(new Aspect(expectedStatus.data())));

    Mockito.when(
            mockClient.batchGetV2(
                nullable(OperationContext.class),
                Mockito.eq(Constants.DATA_CONTRACT_ENTITY_NAME),
                Mockito.eq(ImmutableSet.of(TEST_DATA_CONTRACT_URN)),
                Mockito.eq(CONTRACT_ASPECTS),
                Mockito.eq(false)))
        .thenReturn(
            ImmutableMap.of(
                TEST_DATA_CONTRACT_URN,
                new EntityResponse()
                    .setEntityName(Constants.DATA_CONTRACT_ENTITY_NAME)
                    .setUrn(TEST_DATA_CONTRACT_URN)
                    .setAspects(new EnvelopedAspectMap(dataContractAspects))));

    // Execute resolver
    QueryContext mockContext = Mockito.mock(QueryContext.class);
    Mockito.when(mockContext.getAuthentication()).thenReturn(Mockito.mock(Authentication.class));
    Mockito.when(mockContext.getActorUrn()).thenReturn("urn:li:corpuser:test");
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Dataset parentDataset = new Dataset();
    parentDataset.setUrn(TEST_DATASET_URN.toString());
    Mockito.when(mockEnv.getSource()).thenReturn(parentDataset);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    EntityDataContractResolver resolver =
        new EntityDataContractResolver(mockClient, mockGraphClient);
    DataContract result = resolver.get(mockEnv).get();

    // Assert that the result we get matches the expectations.
    assertEquals(result.getUrn(), TEST_DATA_CONTRACT_URN.toString());
    assertEquals(result.getType(), EntityType.DATA_CONTRACT);

    // Verify Properties
    assertEquals(result.getProperties().getDataQuality().size(), 1);
    assertEquals(result.getProperties().getFreshness().size(), 1);
    assertEquals(result.getProperties().getSchema().size(), 1);
    assertEquals(
        result.getProperties().getDataQuality().get(0).getAssertion().getUrn(),
        TEST_QUALITY_ASSERTION_URN.toString());
    assertEquals(
        result.getProperties().getFreshness().get(0).getAssertion().getUrn(),
        TEST_FRESHNESS_ASSERTION_URN.toString());
    assertEquals(
        result.getProperties().getSchema().get(0).getAssertion().getUrn(),
        TEST_SCHEMA_ASSERTION_URN.toString());

    // Verify Status
    assertEquals(result.getStatus().getState().toString(), expectedStatus.getState().toString());
  }

  @Test
  public void testGetSuccessNoContracts() throws Exception {
    GraphClient mockGraphClient = Mockito.mock(GraphClient.class);
    EntityClient mockClient = Mockito.mock(EntityClient.class);

    Mockito.when(
            mockGraphClient.getRelatedEntities(
                Mockito.eq(TEST_DATASET_URN.toString()),
                Mockito.eq(ImmutableSet.of(CONTRACT_FOR_RELATIONSHIP)),
                Mockito.eq(RelationshipDirection.INCOMING),
                Mockito.eq(0),
                Mockito.eq(CONTRACT_PAGE_SIZE),
                Mockito.anyString()))
        .thenReturn(
            new EntityRelationships()
                .setTotal(0)
                .setCount(0)
                .setStart(0)
                .setRelationships(new EntityRelationshipArray(Collections.emptyList())));

    EntityDataContractResolver resolver =
        new EntityDataContractResolver(mockClient, mockGraphClient);

    // Execute resolver
    QueryContext mockContext = Mockito.mock(QueryContext.class);
    Mockito.when(mockContext.getAuthentication()).thenReturn(Mockito.mock(Authentication.class));
    Mockito.when(mockContext.getActorUrn()).thenReturn("urn:li:corpuser:test");
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Dataset parentDataset = new Dataset();
    parentDataset.setUrn(TEST_DATASET_URN.toString());
    Mockito.when(mockEnv.getSource()).thenReturn(parentDataset);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    DataContract result = resolver.get(mockEnv).get();

    assertNull(result);
    Mockito.verifyNoMoreInteractions(mockClient);
  }

  private static EntityResponse contractResponse(final Urn urn, final boolean removed) {
    return contractResponse(urn, removed, null, null);
  }

  private static EntityResponse contractResponse(
      final Urn urn, final Urn stage, final DataContractState state) {
    return contractResponse(urn, false, stage, state);
  }

  private static EntityResponse contractResponse(
      final Urn urn, final boolean removed, final Urn stage, final DataContractState state) {
    final EntityResponse response = keyOnlyResponse(urn);
    final Map<String, EnvelopedAspect> aspects = new HashMap<>(response.getAspects());
    aspects.put(
        Constants.DATA_CONTRACT_PROPERTIES_ASPECT_NAME,
        new EnvelopedAspect()
            .setValue(new Aspect(new DataContractProperties().setEntity(TEST_DATASET_URN).data())));
    if (removed || stage != null) {
      final Status status = new Status().setRemoved(removed);
      if (stage != null) {
        status.setLifecycleStage(stage);
      }
      aspects.put(
          Constants.STATUS_ASPECT_NAME, new EnvelopedAspect().setValue(new Aspect(status.data())));
    }
    if (state != null) {
      aspects.put(
          Constants.DATA_CONTRACT_STATUS_ASPECT_NAME,
          new EnvelopedAspect()
              .setValue(new Aspect(new DataContractStatus().setState(state).data())));
    }
    return response.setAspects(new EnvelopedAspectMap(aspects));
  }

  /** A contract with nothing stored: hard-deleted while its ContractFor edge lingers. */
  private static EntityResponse keyOnlyResponse(final Urn urn) {
    final Map<String, EnvelopedAspect> aspects = new HashMap<>();
    aspects.put(
        Constants.DATA_CONTRACT_KEY_ASPECT_NAME,
        new EnvelopedAspect()
            .setValue(new Aspect(new DataContractKey().setId(urn.getId()).data())));
    return new EntityResponse()
        .setEntityName(Constants.DATA_CONTRACT_ENTITY_NAME)
        .setUrn(urn)
        .setAspects(new EnvelopedAspectMap(aspects));
  }

  /** Resolves with the given contracts related to the dataset, returned in this order, paged. */
  private static DataContract resolve(final Map<Urn, EntityResponse> contracts) throws Exception {
    final GraphClient mockGraphClient = Mockito.mock(GraphClient.class);
    final EntityClient mockClient = Mockito.mock(EntityClient.class);
    final List<Urn> urns = new ArrayList<>(contracts.keySet());
    for (int start = 0; start == 0 || start < urns.size(); start += CONTRACT_PAGE_SIZE) {
      final ImmutableList.Builder<EntityRelationship> page = ImmutableList.builder();
      for (final Urn urn : urns.subList(start, Math.min(start + CONTRACT_PAGE_SIZE, urns.size()))) {
        page.add(
            new EntityRelationship()
                .setType(CONTRACT_FOR_RELATIONSHIP)
                .setEntity(urn)
                .setCreated(
                    new AuditStamp()
                        .setActor(UrnUtils.getUrn("urn:li:corpuser:test"))
                        .setTime(0L)));
      }
      final EntityRelationshipArray relationships = new EntityRelationshipArray(page.build());
      Mockito.when(
              mockGraphClient.getRelatedEntities(
                  Mockito.eq(TEST_DATASET_URN.toString()),
                  Mockito.eq(ImmutableSet.of(CONTRACT_FOR_RELATIONSHIP)),
                  Mockito.eq(RelationshipDirection.INCOMING),
                  Mockito.eq(start),
                  Mockito.eq(CONTRACT_PAGE_SIZE),
                  Mockito.anyString()))
          .thenReturn(
              new EntityRelationships()
                  .setTotal(urns.size())
                  .setCount(relationships.size())
                  .setStart(start)
                  .setRelationships(relationships));
    }
    Mockito.when(
            mockClient.batchGetV2(
                nullable(OperationContext.class),
                Mockito.eq(Constants.DATA_CONTRACT_ENTITY_NAME),
                Mockito.eq(new HashSet<>(urns)),
                Mockito.eq(CONTRACT_ASPECTS),
                Mockito.eq(false)))
        .thenReturn(contracts);

    final QueryContext mockContext = Mockito.mock(QueryContext.class);
    Mockito.when(mockContext.getAuthentication()).thenReturn(Mockito.mock(Authentication.class));
    Mockito.when(mockContext.getActorUrn()).thenReturn("urn:li:corpuser:test");
    final DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    final Dataset parentDataset = new Dataset();
    parentDataset.setUrn(TEST_DATASET_URN.toString());
    Mockito.when(mockEnv.getSource()).thenReturn(parentDataset);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);
    return new EntityDataContractResolver(mockClient, mockGraphClient).get(mockEnv).get();
  }

  @Test
  public void testSoftDeletedContractSkipped() throws Exception {
    // A contract replaced under a new urn is soft-deleted but keeps its ContractFor edge.
    final Map<Urn, EntityResponse> contracts = new LinkedHashMap<>();
    contracts.put(REMOVED_CONTRACT_URN, contractResponse(REMOVED_CONTRACT_URN, true));
    contracts.put(LIVE_CONTRACT_URN, contractResponse(LIVE_CONTRACT_URN, false));

    assertEquals(resolve(contracts).getUrn(), LIVE_CONTRACT_URN.toString());
  }

  @Test
  public void testOnlySoftDeletedContractsResolveToNull() throws Exception {
    final Map<Urn, EntityResponse> contracts = new LinkedHashMap<>();
    contracts.put(REMOVED_CONTRACT_URN, contractResponse(REMOVED_CONTRACT_URN, true));

    assertNull(resolve(contracts));
  }

  @Test
  public void testLiveContractFoundBeyondTheFirstPage() throws Exception {
    final Map<Urn, EntityResponse> contracts = new LinkedHashMap<>();
    for (int i = 0; i < CONTRACT_PAGE_SIZE; i++) {
      final Urn urn = UrnUtils.getUrn("urn:li:dataContract:a-removed-" + i);
      contracts.put(urn, contractResponse(urn, true));
    }
    contracts.put(LIVE_CONTRACT_URN, contractResponse(LIVE_CONTRACT_URN, false));

    assertEquals(resolve(contracts).getUrn(), LIVE_CONTRACT_URN.toString());
  }

  @Test
  public void testContractWithoutPropertiesSkipped() throws Exception {
    final Map<Urn, EntityResponse> contracts = new LinkedHashMap<>();
    contracts.put(DANGLING_CONTRACT_URN, keyOnlyResponse(DANGLING_CONTRACT_URN));
    contracts.put(LIVE_CONTRACT_URN, contractResponse(LIVE_CONTRACT_URN, false));

    assertEquals(resolve(contracts).getUrn(), LIVE_CONTRACT_URN.toString());
  }

  @Test
  public void testLiveContractPickIsStable() throws Exception {
    // Whatever order the graph returns them in, the first by urn is shown.
    final Map<Urn, EntityResponse> contracts = new LinkedHashMap<>();
    contracts.put(OTHER_CONTRACT_URN, contractResponse(OTHER_CONTRACT_URN, false));
    contracts.put(LIVE_CONTRACT_URN, contractResponse(LIVE_CONTRACT_URN, false));

    assertEquals(resolve(contracts).getUrn(), LIVE_CONTRACT_URN.toString());
  }

  @Test
  public void testArchivedContractSkipped() throws Exception {
    // A retired contract is archived rather than soft-deleted, and keeps its ContractFor edge.
    final Map<Urn, EntityResponse> contracts = new LinkedHashMap<>();
    contracts.put(
        REMOVED_CONTRACT_URN,
        contractResponse(REMOVED_CONTRACT_URN, ARCHIVED_STAGE, DataContractState.ACTIVE));
    contracts.put(LIVE_CONTRACT_URN, contractResponse(LIVE_CONTRACT_URN, false));

    assertEquals(resolve(contracts).getUrn(), LIVE_CONTRACT_URN.toString());
  }

  @Test
  public void testOnlyArchivedContractsResolveToNull() throws Exception {
    final Map<Urn, EntityResponse> contracts = new LinkedHashMap<>();
    contracts.put(
        REMOVED_CONTRACT_URN,
        contractResponse(REMOVED_CONTRACT_URN, ARCHIVED_STAGE, DataContractState.ACTIVE));

    assertNull(resolve(contracts));
  }

  @Test
  public void testActiveContractWinsOverItsDeprecatedPredecessor() throws Exception {
    // The deprecated contract sorts first by urn, but its replacement is shown.
    final Map<Urn, EntityResponse> contracts = new LinkedHashMap<>();
    contracts.put(
        LIVE_CONTRACT_URN,
        contractResponse(LIVE_CONTRACT_URN, DEPRECATED_STAGE, DataContractState.ACTIVE));
    contracts.put(
        OTHER_CONTRACT_URN, contractResponse(OTHER_CONTRACT_URN, null, DataContractState.ACTIVE));

    assertEquals(resolve(contracts).getUrn(), OTHER_CONTRACT_URN.toString());
  }

  @Test
  public void testPublishedCountsAsNoStage() throws Exception {
    final Map<Urn, EntityResponse> contracts = new LinkedHashMap<>();
    contracts.put(
        OTHER_CONTRACT_URN, contractResponse(OTHER_CONTRACT_URN, null, DataContractState.ACTIVE));
    contracts.put(
        LIVE_CONTRACT_URN,
        contractResponse(LIVE_CONTRACT_URN, PUBLISHED_STAGE, DataContractState.ACTIVE));

    assertEquals(resolve(contracts).getUrn(), LIVE_CONTRACT_URN.toString());
  }

  @Test
  public void testDeprecatedContractWinsOverADraft() throws Exception {
    final Map<Urn, EntityResponse> contracts = new LinkedHashMap<>();
    contracts.put(
        LIVE_CONTRACT_URN,
        contractResponse(LIVE_CONTRACT_URN, DRAFT_STAGE, DataContractState.PENDING));
    contracts.put(
        OTHER_CONTRACT_URN,
        contractResponse(OTHER_CONTRACT_URN, DEPRECATED_STAGE, DataContractState.ACTIVE));

    assertEquals(resolve(contracts).getUrn(), OTHER_CONTRACT_URN.toString());
  }

  @Test
  public void testActiveContractWinsOverAPendingOne() throws Exception {
    final Map<Urn, EntityResponse> contracts = new LinkedHashMap<>();
    contracts.put(
        LIVE_CONTRACT_URN, contractResponse(LIVE_CONTRACT_URN, null, DataContractState.PENDING));
    contracts.put(
        OTHER_CONTRACT_URN, contractResponse(OTHER_CONTRACT_URN, null, DataContractState.ACTIVE));

    assertEquals(resolve(contracts).getUrn(), OTHER_CONTRACT_URN.toString());
  }
}
