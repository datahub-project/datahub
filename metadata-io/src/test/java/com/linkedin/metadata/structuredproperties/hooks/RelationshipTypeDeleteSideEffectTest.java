package com.linkedin.metadata.structuredproperties.hooks;

import static com.linkedin.metadata.Constants.RELATIONSHIP_TYPE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.RELATIONSHIP_TYPE_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.RELATIONSHIP_TYPE_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_KEY_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.structured.StructuredPropertySettings;
import com.linkedin.test.metadata.aspect.MockAspectRetriever;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCL;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import io.datahubproject.metadata.context.RetrieverContext;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.testng.annotations.Test;

public class RelationshipTypeDeleteSideEffectTest {

  private static final EntityRegistry TEST_REGISTRY = new TestEntityRegistry();
  private static final EntitySpec RELATIONSHIP_TYPE_SPEC =
      TEST_REGISTRY.getEntitySpec(RELATIONSHIP_TYPE_ENTITY_NAME);

  private static final Urn RELATIONSHIP_TYPE_URN =
      UrnUtils.getUrn("urn:li:relationshipType:governedBy");
  private static final Urn PROPERTY_URN = UrnUtils.getUrn("urn:li:structuredProperty:governedBy");

  private static final RelationshipTypeDeleteSideEffect SIDE_EFFECT =
      new RelationshipTypeDeleteSideEffect()
          .setConfig(
              AspectPluginConfig.builder()
                  .className(RelationshipTypeDeleteSideEffect.class.getName())
                  .enabled(true)
                  .supportedOperations(List.of("UPSERT", "DELETE"))
                  .supportedEntityAspectNames(
                      List.of(
                          AspectPluginConfig.EntityAspectName.builder()
                              .entityName(RELATIONSHIP_TYPE_ENTITY_NAME)
                              .aspectName(RELATIONSHIP_TYPE_KEY_ASPECT_NAME)
                              .build(),
                          AspectPluginConfig.EntityAspectName.builder()
                              .entityName(RELATIONSHIP_TYPE_ENTITY_NAME)
                              .aspectName(STATUS_ASPECT_NAME)
                              .build()))
                  .build());

  @Test
  public void testDeletingTypeDeletesItsProperty() {
    List<MCPItem> deletes =
        deleteSideEffectsOf(RELATIONSHIP_TYPE_KEY_ASPECT_NAME, propertyWithStatus(null));

    assertEquals(deletes.size(), 1);
    assertEquals(deletes.get(0).getUrn(), PROPERTY_URN);
    assertEquals(deletes.get(0).getAspectName(), STRUCTURED_PROPERTY_KEY_ASPECT_NAME);
    assertEquals(deletes.get(0).getChangeType(), ChangeType.DELETE);
  }

  @Test
  public void testStaleSearchHitIsNotDeleted() {
    assertTrue(
        deleteSideEffectsOf(
                RELATIONSHIP_TYPE_KEY_ASPECT_NAME,
                retrieverContext(
                    Map.of(
                        PROPERTY_URN,
                        List.of(
                            new StructuredPropertySettings()
                                .setIsRelationship(true)
                                .setRelationshipType(
                                    UrnUtils.getUrn("urn:li:relationshipType:ownedBy"))))))
            .isEmpty());
  }

  @Test
  public void testDeletingTypeInfoLeavesThePropertyAlone() {
    assertTrue(
        deleteSideEffectsOf(RELATIONSHIP_TYPE_INFO_ASPECT_NAME, propertyWithStatus(null))
            .isEmpty());
  }

  @Test
  public void testSoftDeletingTypeSoftDeletesItsProperty() {
    List<ChangeMCP> writes =
        statusSideEffectsOf(null, new Status().setRemoved(true), propertyWithStatus(null));

    assertEquals(writes.size(), 1);
    assertEquals(writes.get(0).getUrn(), PROPERTY_URN);
    assertTrue(writes.get(0).getAspect(Status.class).isRemoved());
  }

  @Test
  public void testPropertyWriteDoesNotShareTheTypeSystemMetadata() {
    ChangeMCP typeStatus = statusItem(null, new Status().setRemoved(true));

    ChangeMCP write =
        SIDE_EFFECT
            .applyMCPSideEffect(
                OperationFingerprint.EMPTY, List.of(typeStatus), propertyWithStatus(null))
            .findFirst()
            .orElseThrow();

    assertNotSame(write.getSystemMetadata(), typeStatus.getSystemMetadata());
  }

  @Test
  public void testRepeatedSoftDeleteRepairsAMissedProperty() {
    assertEquals(
        statusSideEffectsOf(
                new Status().setRemoved(true),
                new Status().setRemoved(true),
                propertyWithStatus(new Status().setRemoved(false)))
            .size(),
        1);
  }

  @Test
  public void testAlreadySoftDeletedPropertyIsNotRewritten() {
    assertTrue(
        statusSideEffectsOf(
                null,
                new Status().setRemoved(true),
                propertyWithStatus(new Status().setRemoved(true)))
            .isEmpty());
  }

  @Test
  public void testRestoringTypeRestoresItsProperty() {
    List<ChangeMCP> writes =
        statusSideEffectsOf(
            new Status().setRemoved(true),
            new Status().setRemoved(false),
            propertyWithStatus(new Status().setRemoved(true)));

    assertEquals(writes.size(), 1);
    assertEquals(writes.get(0).getAspect(Status.class).isRemoved(), false);
  }

  @Test
  public void testLiveTypeLeavesASoftDeletedPropertyDeleted() {
    assertTrue(
        statusSideEffectsOf(
                null,
                new Status().setRemoved(false),
                propertyWithStatus(new Status().setRemoved(true)))
            .isEmpty());
  }

  private static List<MCPItem> deleteSideEffectsOf(String aspectName, RetrieverContext context) {
    return SIDE_EFFECT
        .postMCPSideEffect(
            OperationFingerprint.EMPTY,
            Set.of(
                TestMCL.builder()
                    .changeType(ChangeType.DELETE)
                    .urn(RELATIONSHIP_TYPE_URN)
                    .entitySpec(RELATIONSHIP_TYPE_SPEC)
                    .aspectSpec(RELATIONSHIP_TYPE_SPEC.getAspectSpec(aspectName))
                    .auditStamp(AuditStampUtils.createDefaultAuditStamp())
                    .build()),
            context)
        .collect(Collectors.toList());
  }

  private static List<ChangeMCP> statusSideEffectsOf(
      @Nullable Status previous, Status status, RetrieverContext context) {
    return SIDE_EFFECT
        .applyMCPSideEffect(
            OperationFingerprint.EMPTY, List.of(statusItem(previous, status)), context)
        .collect(Collectors.toList());
  }

  private static ChangeMCP statusItem(@Nullable Status previous, Status status) {
    TestMCP item =
        (TestMCP)
            TestMCP.ofOneMCP(RELATIONSHIP_TYPE_URN, previous, status, TEST_REGISTRY)
                .iterator()
                .next();
    return item.toBuilder()
        .auditStamp(AuditStampUtils.createDefaultAuditStamp())
        .systemMetadata(SystemMetadataUtils.createDefaultSystemMetadata())
        .build();
  }

  private static RetrieverContext propertyWithStatus(@Nullable Status status) {
    List<RecordTemplate> aspects = new ArrayList<>();
    aspects.add(
        new StructuredPropertySettings()
            .setIsRelationship(true)
            .setRelationshipType(RELATIONSHIP_TYPE_URN));
    if (status != null) {
      aspects.add(status);
    }
    return retrieverContext(Map.of(PROPERTY_URN, aspects));
  }

  private static RetrieverContext retrieverContext(Map<Urn, List<RecordTemplate>> stored) {
    SearchEntityArray hits = new SearchEntityArray();
    stored.keySet().forEach(urn -> hits.add(new SearchEntity().setEntity(urn)));
    SearchRetriever searchRetriever = mock(SearchRetriever.class);
    when(searchRetriever.scroll(
            anyList(),
            any(Filter.class),
            isNull(),
            anyInt(),
            anyList(),
            eq(SearchRetriever.RETRIEVER_SEARCH_FLAGS_NO_CACHE_ALL_VERSIONS_INCLUDE_SOFT_DELETED)))
        .thenReturn(new ScrollResult().setEntities(hits));
    MockAspectRetriever aspectRetriever = new MockAspectRetriever(stored);
    aspectRetriever.setEntityRegistry(TEST_REGISTRY);
    return RetrieverContext.builder()
        .cachingAspectRetriever(aspectRetriever)
        .searchRetriever(searchRetriever)
        .graphRetriever(mock(GraphRetriever.class))
        .build();
  }
}
