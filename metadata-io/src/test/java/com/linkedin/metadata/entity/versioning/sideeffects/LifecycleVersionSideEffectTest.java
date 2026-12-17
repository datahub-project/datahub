package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;
import static com.linkedin.metadata.search.elasticsearch.index.entity.v2.V2LegacySettingsBuilder.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.*;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.lifecycle.LifecycleStageSettings;
import com.linkedin.lifecycle.LifecycleStageTypeInfo;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.test.metadata.aspect.MockAspectRetriever;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestSystemAspect;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.metadata.context.RetrieverContext;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.testng.annotations.Test;

public class LifecycleVersionSideEffectTest {

  private static final TestEntityRegistry TEST_REGISTRY = new TestEntityRegistry();

  private static final Urn VERSION_SET_URN =
      UrnUtils.getUrn("urn:li:versionSet:(test-term,dataset)");
  // V2 has higher sortId — the "effective latest"
  private static final Urn ENTITY_V2_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,term-v2,PROD)");
  // V1 has lower sortId — the sibling
  private static final Urn ENTITY_V1_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,term-v1,PROD)");

  private static final Urn HIDDEN_STAGE_URN =
      UrnUtils.getUrn("urn:li:lifecycleStageType:DRAFT"); // hideInSearch=true
  private static final Urn VISIBLE_STAGE_URN =
      UrnUtils.getUrn("urn:li:lifecycleStageType:PUBLISHED"); // hideInSearch=false

  private static final AspectPluginConfig TEST_PLUGIN_CONFIG =
      AspectPluginConfig.builder()
          .className(LifecycleVersionSideEffect.class.getName())
          .enabled(true)
          .supportedOperations(List.of("CREATE", "UPSERT", "RESTATE"))
          .supportedEntityAspectNames(
              List.of(
                  AspectPluginConfig.EntityAspectName.builder()
                      .entityName(ALL)
                      .aspectName(STATUS_ASPECT_NAME)
                      .build()))
          .build();

  // ---------------------------------------------------------------------------
  // No-op guard cases
  // ---------------------------------------------------------------------------

  @Test
  public void testNonStatusAspect_noOp() {
    MockAspectRetriever aspectRetriever = buildAspectRetriever(v2IsLatest(), v1NotLatest());
    RetrieverContext ctx = buildContext(aspectRetriever, mock(SearchRetriever.class));

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_V2_URN)
            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(VERSION_PROPERTIES_ASPECT_NAME))
            .recordTemplate(
                new VersionProperties()
                    .setVersionSet(VERSION_SET_URN)
                    .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
                    .setVersion(new VersionTag().setVersionTag("v2"))
                    .setSortId("bbb"))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(aspectRetriever);

    List<ChangeMCP> results = runSideEffect(changeItem, ctx);

    assertEquals(results.size(), 0, "Non-status aspect must produce no side effects");
  }

  @Test
  public void testStatusChangeOnNonVersionedEntity_noOp() {
    Urn nonVersionedUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,unversioned,PROD)");
    // No versionProperties for this URN
    MockAspectRetriever aspectRetriever = buildAspectRetriever();
    RetrieverContext ctx = buildContext(aspectRetriever, mock(SearchRetriever.class));

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(nonVersionedUrn)
            .aspectName(STATUS_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(STATUS_ASPECT_NAME))
            .recordTemplate(new Status().setLifecycleStage(HIDDEN_STAGE_URN))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(aspectRetriever);

    List<ChangeMCP> results = runSideEffect(changeItem, ctx);

    assertEquals(results.size(), 0, "Non-versioned entity must produce no side effects");
  }

  @Test
  public void testNoLifecycleStageChange_noOp() {
    MockAspectRetriever aspectRetriever = buildAspectRetriever(v2IsLatest(), v1NotLatest());
    RetrieverContext ctx = buildContext(aspectRetriever, mock(SearchRetriever.class));

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_V2_URN)
            .aspectName(STATUS_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(STATUS_ASPECT_NAME))
            // Both prev and new have the same hidden stage
            .recordTemplate(new Status().setLifecycleStage(HIDDEN_STAGE_URN))
            .previousSystemAspect(
                buildPreviousAspect(
                    ENTITY_V2_URN, entitySpec, new Status().setLifecycleStage(HIDDEN_STAGE_URN)))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(aspectRetriever);

    List<ChangeMCP> results = runSideEffect(changeItem, ctx);

    assertEquals(results.size(), 0, "Unchanged lifecycle stage must produce no side effects");
  }

  @Test
  public void testNonLatestGoesHidden_noOp() {
    // ENTITY_V1 (isLatest=false) goes hidden — should not trigger anything
    MockAspectRetriever aspectRetriever =
        buildAspectRetriever(v2IsLatest(), v1NotLatest(), classicSetNaming(ENTITY_V2_URN));
    RetrieverContext ctx = buildContext(aspectRetriever, mock(SearchRetriever.class));

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_V1_URN)
            .aspectName(STATUS_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(STATUS_ASPECT_NAME))
            .recordTemplate(new Status().setLifecycleStage(HIDDEN_STAGE_URN))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(aspectRetriever);

    List<ChangeMCP> results = runSideEffect(changeItem, ctx);

    assertEquals(results.size(), 0, "Non-latest going hidden must produce no side effects");
  }

  // ---------------------------------------------------------------------------
  // Latest goes hidden
  // ---------------------------------------------------------------------------

  @Test
  public void testLatestGoesHidden_promotesNextVisibleSibling() {
    // ENTITY_V2 (isLatest=true) enters hidden stage; ENTITY_V1 is visible (no status aspect)
    // Expect: demote V2, promote V1, update VersionSetProperties
    MockAspectRetriever aspectRetriever =
        buildAspectRetriever(v2IsLatest(), v1NotLatest(), classicSetNaming(ENTITY_V2_URN));
    SearchRetriever searchRetriever = stubSiblings(List.of(ENTITY_V2_URN, ENTITY_V1_URN));
    RetrieverContext ctx = buildContext(aspectRetriever, searchRetriever);

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_V2_URN)
            .aspectName(STATUS_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(STATUS_ASPECT_NAME))
            .recordTemplate(new Status().setLifecycleStage(HIDDEN_STAGE_URN))
            // No previous status → previous lifecycleStage is null (visible)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(aspectRetriever);

    List<ChangeMCP> results = runSideEffect(changeItem, ctx);

    assertEquals(results.size(), 3, "Expected demote V2 + promote V1 + VSP update");
    assertEquals(VersionSetFixture.flagWritten(results, ENTITY_V2_URN), Boolean.FALSE);
    assertEquals(VersionSetFixture.flagWritten(results, ENTITY_V1_URN), Boolean.TRUE);

    MCPItem vspUpdate = VersionSetFixture.setWrites(results, VERSION_SET_URN).get(0);
    assertEquals(vspUpdate.getUrn(), VERSION_SET_URN);
    assertEquals(vspUpdate.getAspectName(), VERSION_SET_PROPERTIES_ASPECT_NAME);
    assertEquals(vspUpdate.getAspect(VersionSetProperties.class).getLatest(), ENTITY_V1_URN);
    assertTrue(vspUpdate.getHeader(HTTP_HEADER_IF_VERSION_MATCH).isEmpty());
  }

  @Test
  public void testLatestGoesHidden_noVisibleSibling_onlyDemotes() {
    // ENTITY_V1 is also in a hidden stage → no visible sibling → only demote V2
    MockAspectRetriever aspectRetriever =
        buildAspectRetriever(
            v2IsLatest(),
            v1NotLatest(),
            // ENTITY_V1 status: hidden
            Map.entry(ENTITY_V1_URN, new Status().setLifecycleStage(HIDDEN_STAGE_URN)),
            classicSetNaming(ENTITY_V2_URN));

    SearchRetriever searchRetriever = stubSiblings(List.of(ENTITY_V2_URN, ENTITY_V1_URN));
    RetrieverContext ctx = buildContext(aspectRetriever, searchRetriever);

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_V2_URN)
            .aspectName(STATUS_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(STATUS_ASPECT_NAME))
            .recordTemplate(new Status().setLifecycleStage(HIDDEN_STAGE_URN))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(aspectRetriever);

    List<ChangeMCP> results = runSideEffect(changeItem, ctx);

    assertEquals(results.size(), 1, "Only demotion when all siblings are hidden");
    assertEquals(results.get(0).getUrn(), ENTITY_V2_URN);
    assertFalse(results.get(0).getAspect(VersionProperties.class).isIsLatest());
  }

  // ---------------------------------------------------------------------------
  // Version sets with a HEAD
  // ---------------------------------------------------------------------------

  private Map.Entry<Urn, VersionSetProperties> setWithHead(Urn head) {
    VersionSetProperties properties =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setLatest(ENTITY_V2_URN);
    if (head != null) {
      properties.setHead(head);
    }
    return Map.entry(VERSION_SET_URN, properties);
  }

  /** V1 as HEAD of the set: labelled HEAD, no isLatest. */
  private Map.Entry<Urn, VersionProperties> v1Head() {
    return Map.entry(
        ENTITY_V1_URN,
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag(VersionSnapshotMarker.HEAD_LABEL))
            .setSortId("0"));
  }

  private ChangeItemImpl goesHidden(Urn urn, MockAspectRetriever aspectRetriever) {
    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    return ChangeItemImpl.builder()
        .urn(urn)
        .aspectName(STATUS_ASPECT_NAME)
        .entitySpec(entitySpec)
        .aspectSpec(entitySpec.getAspectSpec(STATUS_ASPECT_NAME))
        .recordTemplate(new Status().setLifecycleStage(HIDDEN_STAGE_URN))
        .auditStamp(AuditStampUtils.createDefaultAuditStamp())
        .build(aspectRetriever);
  }

  @Test
  public void testHeadSet_stageChangeOnHeadIsNoOp() {
    // HEAD carries a stray isLatest=true and V2 is visible, so without the HEAD guard hiding HEAD
    // would demote it and promote V2.
    Map.Entry<Urn, VersionProperties> head = v1Head();
    head.getValue().setIsLatest(true);
    MockAspectRetriever aspectRetriever =
        buildAspectRetriever(v2IsLatest(), head, setWithHead(ENTITY_V1_URN));
    RetrieverContext ctx =
        buildContext(aspectRetriever, stubSiblings(List.of(ENTITY_V2_URN, ENTITY_V1_URN)));

    assertEquals(runSideEffect(goesHidden(ENTITY_V1_URN, aspectRetriever), ctx).size(), 0);
  }

  @Test
  public void testHeadSet_latestSnapshotGoingHiddenDoesNotPromoteHead() {
    // Intended behaviour: the snapshot is demoted and HEAD is never promoted. Moving latest back
    // to HEAD when the last snapshot is hidden is not handled (hard delete is).
    MockAspectRetriever aspectRetriever =
        buildAspectRetriever(v2IsLatest(), v1Head(), setWithHead(ENTITY_V1_URN));
    RetrieverContext ctx =
        buildContext(aspectRetriever, stubSiblings(List.of(ENTITY_V2_URN, ENTITY_V1_URN)));

    List<ChangeMCP> results = runSideEffect(goesHidden(ENTITY_V2_URN, aspectRetriever), ctx);

    assertEquals(results.size(), 1);
    assertEquals(results.get(0).getUrn(), ENTITY_V2_URN);
    assertFalse(results.get(0).getAspect(VersionProperties.class).isIsLatest());
  }

  @Test
  public void testHeadSet_promotionKeepsTheSetsServerManagedFields() {
    Urn head = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,head,PROD)");
    Map.Entry<Urn, VersionSetProperties> set = setWithHead(head);
    set.getValue()
        .setUrnKeyField("name")
        .setLastServerLabel(2L)
        .setCustomProperties(new StringMap(Map.of("owner", "team-a")));
    MockAspectRetriever aspectRetriever = buildAspectRetriever(v2IsLatest(), v1NotLatest(), set);
    RetrieverContext ctx =
        buildContext(aspectRetriever, stubSiblings(List.of(ENTITY_V2_URN, ENTITY_V1_URN)));

    List<ChangeMCP> results = runSideEffect(goesHidden(ENTITY_V2_URN, aspectRetriever), ctx);

    VersionSetProperties written =
        results.stream()
            .filter(r -> r.getUrn().equals(VERSION_SET_URN))
            .findFirst()
            .get()
            .getAspect(VersionSetProperties.class);
    assertEquals(written.getLatest(), ENTITY_V1_URN);
    assertTrue(
        results.stream()
            .filter(r -> r.getUrn().equals(VERSION_SET_URN))
            .findFirst()
            .get()
            .getHeader(HTTP_HEADER_IF_VERSION_MATCH)
            .isPresent(),
        "a set with a HEAD is written only if it is still the row the update was computed from");
    assertEquals(written.getHead(), head);
    assertEquals(written.getUrnKeyField(), "name");
    assertEquals(written.getLastServerLabel(), Long.valueOf(2L));
    assertEquals(written.getCustomProperties().get("owner"), "team-a");
  }

  // ---------------------------------------------------------------------------
  // Returning from hidden
  // ---------------------------------------------------------------------------

  @Test
  public void testReturnsFromHidden_isBestVisible_noCurrentLatest_onlyPromotes() {
    // ENTITY_V2 (isLatest=false, was in DRAFT) returns to visible
    // ENTITY_V1 is also hidden → ENTITY_V2 is best visible, and no current effective-latest exists
    VersionProperties v2Hidden =
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v2"))
            .setSortId("bbb")
            .setIsLatest(false);
    VersionProperties v1Hidden =
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v1"))
            .setSortId("aaa")
            .setIsLatest(false);

    MockAspectRetriever aspectRetriever =
        buildAspectRetriever(
            Map.entry(ENTITY_V2_URN, v2Hidden),
            Map.entry(ENTITY_V1_URN, v1Hidden),
            Map.entry(ENTITY_V1_URN, new Status().setLifecycleStage(HIDDEN_STAGE_URN)),
            classicSetNaming(ENTITY_V2_URN));

    SearchRetriever searchRetriever = stubSiblings(List.of(ENTITY_V2_URN, ENTITY_V1_URN));
    RetrieverContext ctx = buildContext(aspectRetriever, searchRetriever);

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_V2_URN)
            .aspectName(STATUS_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(STATUS_ASPECT_NAME))
            .recordTemplate(new Status()) // clearing stage → visible
            .previousSystemAspect(
                buildPreviousAspect(
                    ENTITY_V2_URN, entitySpec, new Status().setLifecycleStage(HIDDEN_STAGE_URN)))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(aspectRetriever);

    List<ChangeMCP> results = runSideEffect(changeItem, ctx);

    // V2 is promoted; the set already names it, so a set write, if any, keeps it.
    assertEquals(VersionSetFixture.flagWritten(results, ENTITY_V2_URN), Boolean.TRUE);
    assertNull(VersionSetFixture.flagWritten(results, ENTITY_V1_URN));
    VersionSetFixture.setWrites(results, VERSION_SET_URN)
        .forEach(write -> assertVersionSetLatest(write, ENTITY_V2_URN));
  }

  @Test
  public void testReturnsFromHidden_isBestVisible_demotesCurrentLatest() {
    // ENTITY_V2 (isLatest=false) returns from DRAFT; ENTITY_V1 (isLatest=true, lower sortId)
    // is the current effective-latest → demote V1, promote V2
    VersionProperties v2Hidden =
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v2"))
            .setSortId("bbb")
            .setIsLatest(false);
    VersionProperties v1AsLatest =
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v1"))
            .setSortId("aaa")
            .setIsLatest(true);

    MockAspectRetriever aspectRetriever =
        buildAspectRetriever(
            Map.entry(ENTITY_V2_URN, v2Hidden),
            Map.entry(ENTITY_V1_URN, v1AsLatest),
            classicSetNaming(ENTITY_V1_URN));

    SearchRetriever searchRetriever = stubSiblings(List.of(ENTITY_V2_URN, ENTITY_V1_URN));
    RetrieverContext ctx = buildContext(aspectRetriever, searchRetriever);

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_V2_URN)
            .aspectName(STATUS_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(STATUS_ASPECT_NAME))
            .recordTemplate(new Status()) // returning to no stage → visible
            .previousSystemAspect(
                buildPreviousAspect(
                    ENTITY_V2_URN, entitySpec, new Status().setLifecycleStage(HIDDEN_STAGE_URN)))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(aspectRetriever);

    List<ChangeMCP> results = runSideEffect(changeItem, ctx);

    assertEquals(results.size(), 3, "Expected demote V1 + promote V2 + set-latest update");
    assertEquals(VersionSetFixture.flagWritten(results, ENTITY_V1_URN), Boolean.FALSE);
    assertEquals(VersionSetFixture.flagWritten(results, ENTITY_V2_URN), Boolean.TRUE);

    // The set must follow the published version, or the next version is created against a
    // stale latest.
    assertVersionSetLatest(
        VersionSetFixture.setWrites(results, VERSION_SET_URN).get(0), ENTITY_V2_URN);
  }

  @Test
  public void testReturnsFromHidden_missingFromSearch_stillPromoted() {
    // V2 was created moments ago and is not in the search index yet; search returns only V1.
    // V2 has the higher stored sortId, so publishing it must still demote V1 and promote V2.
    VersionProperties v2Hidden =
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v2"))
            .setSortId("bbb")
            .setIsLatest(false);
    VersionProperties v1AsLatest =
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v1"))
            .setSortId("aaa")
            .setIsLatest(true);

    MockAspectRetriever aspectRetriever =
        buildAspectRetriever(
            Map.entry(ENTITY_V2_URN, v2Hidden),
            Map.entry(ENTITY_V1_URN, v1AsLatest),
            classicSetNaming(ENTITY_V1_URN));

    SearchRetriever searchRetriever = stubSiblings(List.of(ENTITY_V1_URN));
    RetrieverContext ctx = buildContext(aspectRetriever, searchRetriever);

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_V2_URN)
            .aspectName(STATUS_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(STATUS_ASPECT_NAME))
            .recordTemplate(new Status())
            .previousSystemAspect(
                buildPreviousAspect(
                    ENTITY_V2_URN, entitySpec, new Status().setLifecycleStage(HIDDEN_STAGE_URN)))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(aspectRetriever);

    List<ChangeMCP> results = runSideEffect(changeItem, ctx);

    assertEquals(results.size(), 3, "Expected demote V1 + promote V2 + set-latest update");
    assertEquals(VersionSetFixture.flagWritten(results, ENTITY_V1_URN), Boolean.FALSE);
    assertEquals(VersionSetFixture.flagWritten(results, ENTITY_V2_URN), Boolean.TRUE);
    assertVersionSetLatest(
        VersionSetFixture.setWrites(results, VERSION_SET_URN).get(0), ENTITY_V2_URN);
  }

  @Test
  public void testReturnsFromHidden_softDeleted_noOp() {
    // A soft-deleted V2 leaves its hidden stage; it must not take over as latest.
    VersionProperties v2Hidden =
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v2"))
            .setSortId("bbb")
            .setIsLatest(false);
    VersionProperties v1AsLatest =
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v1"))
            .setSortId("aaa")
            .setIsLatest(true);

    MockAspectRetriever aspectRetriever =
        buildAspectRetriever(
            Map.entry(ENTITY_V2_URN, v2Hidden), Map.entry(ENTITY_V1_URN, v1AsLatest));
    RetrieverContext ctx = buildContext(aspectRetriever, stubSiblings(List.of(ENTITY_V1_URN)));

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_V2_URN)
            .aspectName(STATUS_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(STATUS_ASPECT_NAME))
            .recordTemplate(new Status().setRemoved(true))
            .previousSystemAspect(
                buildPreviousAspect(
                    ENTITY_V2_URN,
                    entitySpec,
                    new Status().setRemoved(true).setLifecycleStage(HIDDEN_STAGE_URN)))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(aspectRetriever);

    assertEquals(runSideEffect(changeItem, ctx).size(), 0);
  }

  @Test
  public void testReturnsFromHidden_noVersionsInSearch_demotesStoredLatest() {
    // Neither version is indexed yet, so search returns nothing. The set's stored latest (V1)
    // must still be demoted when V2 is published, or both versions end up latest.
    VersionProperties v2Hidden =
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v2"))
            .setSortId("bbb")
            .setIsLatest(false);
    VersionProperties v1AsLatest =
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v1"))
            .setSortId("aaa")
            .setIsLatest(true);
    VersionSetProperties setWithV1Latest =
        new VersionSetProperties()
            .setLatest(ENTITY_V1_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING);

    MockAspectRetriever aspectRetriever =
        buildAspectRetriever(
            Map.entry(ENTITY_V2_URN, v2Hidden),
            Map.entry(ENTITY_V1_URN, v1AsLatest),
            Map.entry(VERSION_SET_URN, setWithV1Latest));
    RetrieverContext ctx = buildContext(aspectRetriever, stubSiblings(List.of()));

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_V2_URN)
            .aspectName(STATUS_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(STATUS_ASPECT_NAME))
            .recordTemplate(new Status())
            .previousSystemAspect(
                buildPreviousAspect(
                    ENTITY_V2_URN, entitySpec, new Status().setLifecycleStage(HIDDEN_STAGE_URN)))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(aspectRetriever);

    List<ChangeMCP> results = runSideEffect(changeItem, ctx);

    assertEquals(results.size(), 3, "Expected demote V1 + promote V2 + set-latest update");
    assertEquals(VersionSetFixture.flagWritten(results, ENTITY_V1_URN), Boolean.FALSE);
    assertEquals(VersionSetFixture.flagWritten(results, ENTITY_V2_URN), Boolean.TRUE);
    assertVersionSetLatest(
        VersionSetFixture.setWrites(results, VERSION_SET_URN).get(0), ENTITY_V2_URN);
  }

  @Test
  public void testReturnsFromHidden_storedLatestSoftDeleted_promotesReturningVersion() {
    // V2 (higher sortId) is the stored latest but soft-deleted, so search omits it. Publishing
    // V1 must promote V1 and demote V2, not treat the deleted V2 as the best visible version.
    VersionProperties v2DeletedLatest =
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v2"))
            .setSortId("bbb")
            .setIsLatest(true);
    VersionProperties v1Hidden =
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v1"))
            .setSortId("aaa")
            .setIsLatest(false);
    VersionSetProperties setWithV2Latest =
        new VersionSetProperties()
            .setLatest(ENTITY_V2_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING);

    MockAspectRetriever aspectRetriever =
        buildAspectRetriever(
            Map.entry(ENTITY_V2_URN, v2DeletedLatest),
            Map.entry(ENTITY_V2_URN, new Status().setRemoved(true)),
            Map.entry(ENTITY_V1_URN, v1Hidden),
            Map.entry(VERSION_SET_URN, setWithV2Latest));
    RetrieverContext ctx = buildContext(aspectRetriever, stubSiblings(List.of(ENTITY_V1_URN)));

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_V1_URN)
            .aspectName(STATUS_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(STATUS_ASPECT_NAME))
            .recordTemplate(new Status())
            .previousSystemAspect(
                buildPreviousAspect(
                    ENTITY_V1_URN, entitySpec, new Status().setLifecycleStage(HIDDEN_STAGE_URN)))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(aspectRetriever);

    List<ChangeMCP> results = runSideEffect(changeItem, ctx);

    assertEquals(results.size(), 3, "Expected demote V2 + promote V1 + set-latest update");
    assertEquals(VersionSetFixture.flagWritten(results, ENTITY_V2_URN), Boolean.FALSE);
    assertEquals(VersionSetFixture.flagWritten(results, ENTITY_V1_URN), Boolean.TRUE);
    assertVersionSetLatest(
        VersionSetFixture.setWrites(results, VERSION_SET_URN).get(0), ENTITY_V1_URN);
  }

  private static void assertVersionSetLatest(MCPItem item, Urn expectedLatest) {
    assertEquals(item.getUrn(), VERSION_SET_URN);
    assertEquals(item.getAspectName(), VERSION_SET_PROPERTIES_ASPECT_NAME);
    assertEquals(item.getAspect(VersionSetProperties.class).getLatest(), expectedLatest);
  }

  @Test
  public void testReturnsFromHidden_notBestVisible_noOp() {
    // ENTITY_V1 (lower sortId) returns from hidden, but ENTITY_V2 is visible with higher sortId
    // → V1 is not the best visible sibling, so nothing should happen
    VersionProperties v2Visible =
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v2"))
            .setSortId("bbb")
            .setIsLatest(true);
    VersionProperties v1Hidden =
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v1"))
            .setSortId("aaa")
            .setIsLatest(false);

    MockAspectRetriever aspectRetriever =
        buildAspectRetriever(
            Map.entry(ENTITY_V2_URN, v2Visible),
            Map.entry(ENTITY_V1_URN, v1Hidden),
            classicSetNaming(ENTITY_V2_URN));

    SearchRetriever searchRetriever = stubSiblings(List.of(ENTITY_V2_URN, ENTITY_V1_URN));
    RetrieverContext ctx = buildContext(aspectRetriever, searchRetriever);

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_V1_URN)
            .aspectName(STATUS_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(STATUS_ASPECT_NAME))
            .recordTemplate(new Status()) // returning to visible
            .previousSystemAspect(
                buildPreviousAspect(
                    ENTITY_V1_URN, entitySpec, new Status().setLifecycleStage(HIDDEN_STAGE_URN)))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(aspectRetriever);

    List<ChangeMCP> results = runSideEffect(changeItem, ctx);

    assertEquals(results.size(), 0, "V1 is not the best visible sibling — expect no-op");
  }

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------

  /** The stored set, classic, naming {@code latest}. */
  private static Map.Entry<Urn, VersionSetProperties> classicSetNaming(Urn latest) {
    return Map.entry(
        VERSION_SET_URN,
        new VersionSetProperties()
            .setLatest(latest)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING));
  }

  /** Builds a VersionProperties for ENTITY_V2 with isLatest=true. */
  private Map.Entry<Urn, VersionProperties> v2IsLatest() {
    return Map.entry(
        ENTITY_V2_URN,
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v2"))
            .setSortId("bbb")
            .setIsLatest(true));
  }

  /** Builds a VersionProperties for ENTITY_V1 with isLatest=false. */
  private Map.Entry<Urn, VersionProperties> v1NotLatest() {
    return Map.entry(
        ENTITY_V1_URN,
        new VersionProperties()
            .setVersionSet(VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v1"))
            .setSortId("aaa")
            .setIsLatest(false));
  }

  /**
   * Builds a MockAspectRetriever pre-loaded with: - The DRAFT (hidden) and PUBLISHED (visible)
   * stage type info - Any additional URN→RecordTemplate entries passed as entries
   */
  @SafeVarargs
  private MockAspectRetriever buildAspectRetriever(
      Map.Entry<Urn, ? extends RecordTemplate>... entries) {
    LifecycleStageTypeInfo hiddenInfo =
        new LifecycleStageTypeInfo()
            .setName("Draft")
            .setSettings(new LifecycleStageSettings().setHideInSearch(true))
            .setCreated(AuditStampUtils.createDefaultAuditStamp())
            .setLastModified(AuditStampUtils.createDefaultAuditStamp());

    LifecycleStageTypeInfo visibleInfo =
        new LifecycleStageTypeInfo()
            .setName("Published")
            .setSettings(new LifecycleStageSettings().setHideInSearch(false))
            .setCreated(AuditStampUtils.createDefaultAuditStamp())
            .setLastModified(AuditStampUtils.createDefaultAuditStamp());

    Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(HIDDEN_STAGE_URN, List.of(hiddenInfo));
    data.put(VISIBLE_STAGE_URN, List.of(visibleInfo));

    for (Map.Entry<Urn, ? extends RecordTemplate> entry : entries) {
      data.computeIfAbsent(entry.getKey(), k -> new java.util.ArrayList<>()).add(entry.getValue());
    }

    MockAspectRetriever retriever = new MockAspectRetriever(data);
    retriever.setEntityRegistry(TEST_REGISTRY);
    return retriever;
  }

  private RetrieverContext buildContext(
      MockAspectRetriever aspectRetriever, SearchRetriever searchRetriever) {
    return RetrieverContext.builder()
        .searchRetriever(searchRetriever)
        .aspectRetriever(aspectRetriever)
        .graphRetriever(mock(GraphRetriever.class))
        .build();
  }

  private SearchRetriever stubSiblings(List<Urn> siblingUrns) {
    SearchEntityArray entities = new SearchEntityArray();
    for (Urn urn : siblingUrns) {
      entities.add(new SearchEntity().setEntity(urn));
    }
    ScrollResult scrollResult = new ScrollResult();
    scrollResult.setEntities(entities);
    scrollResult.setNumEntities(entities.size());

    SearchRetriever retriever = mock(SearchRetriever.class);
    when(retriever.scroll(anyList(), any(Filter.class), any(), anyInt(), anyList(), any()))
        .thenReturn(scrollResult);
    return retriever;
  }

  private TestSystemAspect buildPreviousAspect(Urn urn, EntitySpec entitySpec, Status status) {
    return TestSystemAspect.builder()
        .urn(urn)
        .version(0)
        .recordTemplate(status)
        .entitySpec(entitySpec)
        .aspectSpec(entitySpec.getAspectSpec(STATUS_ASPECT_NAME))
        .systemMetadata(new SystemMetadata().setVersion("1"))
        .auditStamp(AuditStampUtils.createDefaultAuditStamp())
        .build();
  }

  private List<ChangeMCP> runSideEffect(ChangeItemImpl changeItem, RetrieverContext ctx) {
    LifecycleVersionSideEffect sideEffect = new LifecycleVersionSideEffect();
    sideEffect.setConfig(TEST_PLUGIN_CONFIG);
    return sideEffect
        .applyMCPSideEffect(
            mock(OperationFingerprint.class), Collections.singletonList(changeItem), ctx)
        .collect(Collectors.toList());
  }

  // ---------------------------------------------------------------------------
  // Soft delete, restore and stage changes decided by the latest rule, once per set per batch
  // ---------------------------------------------------------------------------

  private static final Urn CHURN = VersionSetFixture.versionSet("churn");
  private static final Urn C1 = VersionSetFixture.dataset("churn-v1");
  private static final Urn C2 = VersionSetFixture.dataset("churn-v2");
  private static final Urn C3 = VersionSetFixture.dataset("churn-v3");

  /** Model "churn": v1, v2, v3; v3 latest and flagged; v1 and v2 flagged not latest. */
  private static VersionSetFixture churn() {
    return new VersionSetFixture()
        .stored(
            CHURN,
            VersionSetFixture.classicSet(C3).setCustomProperties(new StringMap(Map.of("a", "b"))))
        .stored(C3, VersionSetFixture.version(CHURN, "3", true))
        .stored(C2, VersionSetFixture.version(CHURN, "2", false))
        .stored(C1, VersionSetFixture.version(CHURN, "1", false))
        .indexed(CHURN, C3, C2, C1);
  }

  private static Status removed() {
    return new Status().setRemoved(true);
  }

  private static ChangeItemImpl softDelete(Urn urn) {
    return VersionSetFixture.statusWrite(urn, removed(), null);
  }

  private static ChangeItemImpl restore(Urn urn) {
    return VersionSetFixture.statusWrite(urn, new Status().setRemoved(false), removed());
  }

  private static ChangeItemImpl hide(Urn urn) {
    return VersionSetFixture.statusWrite(urn, VersionSetFixture.hidden(), null);
  }

  private static MCPItem onlySetWrite(List<? extends MCPItem> results, Urn set) {
    final List<? extends MCPItem> writes = VersionSetFixture.setWrites(results, set);
    assertEquals(writes.size(), 1, VersionSetFixture.describe(results));
    return writes.get(0);
  }

  private static Urn latestWritten(List<? extends MCPItem> results, Urn set) {
    return onlySetWrite(results, set).getAspect(VersionSetProperties.class).getLatest();
  }

  @Test
  public void testSoftDeleteLatest_promotesNextVisible() {
    final List<ChangeMCP> results = churn().lifecycleSideEffect(List.of(softDelete(C3)));

    final MCPItem setWrite = onlySetWrite(results, CHURN);
    final VersionSetProperties written = setWrite.getAspect(VersionSetProperties.class);
    assertEquals(written.getLatest(), C2);
    assertEquals(written.getCustomProperties().get("a"), "b");
    assertTrue(
        setWrite.getHeader(HTTP_HEADER_IF_VERSION_MATCH).isEmpty(),
        "classic in-transaction set writes stay unconditional");
    assertEquals(VersionSetFixture.flagWritten(results, C2), Boolean.TRUE);
    assertEquals(VersionSetFixture.flagWritten(results, C3), Boolean.FALSE);
    assertNull(VersionSetFixture.flagWritten(results, C1));
  }

  @Test
  public void testRestoreLatest_repromotes() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(CHURN, VersionSetFixture.classicSet(C2))
            .stored(C3, VersionSetFixture.version(CHURN, "3", false), removed())
            .stored(C2, VersionSetFixture.version(CHURN, "2", true))
            .stored(C1, VersionSetFixture.version(CHURN, "1", false))
            .indexed(CHURN, C3, C2, C1);

    final List<ChangeMCP> results = fixture.lifecycleSideEffect(List.of(restore(C3)));

    assertEquals(latestWritten(results, CHURN), C3);
    assertTrue(onlySetWrite(results, CHURN).getHeader(HTTP_HEADER_IF_VERSION_MATCH).isEmpty());
    assertEquals(VersionSetFixture.flagWritten(results, C3), Boolean.TRUE);
    assertEquals(VersionSetFixture.flagWritten(results, C2), Boolean.FALSE);
  }

  @Test
  public void testRestoreLowerMember_noPointerMove() {
    // v1 has no flag: once visible again, default search would show it as a second latest.
    final VersionSetFixture fixture = churn().stored(C1, removed());
    final VersionSetFixture withUnflaggedV1 =
        new VersionSetFixture()
            .stored(CHURN, VersionSetFixture.classicSet(C3))
            .stored(C3, VersionSetFixture.version(CHURN, "3", true))
            .stored(C2, VersionSetFixture.version(CHURN, "2", false))
            .stored(C1, VersionSetFixture.version(CHURN, "1"), removed())
            .indexed(CHURN, C3, C2, C1);

    final List<ChangeMCP> results = withUnflaggedV1.lifecycleSideEffect(List.of(restore(C1)));

    assertTrue(VersionSetFixture.setWrites(results, CHURN).isEmpty());
    assertEquals(VersionSetFixture.flagWritten(results, C1), Boolean.FALSE);
    assertEquals(results.size(), 1, VersionSetFixture.describe(results));
    // A restored member whose flag is already false needs no write.
    assertTrue(fixture.lifecycleSideEffect(List.of(restore(C1))).isEmpty());
  }

  @Test
  public void testLatestGoesHidden_moreThan50Versions_pagesToNextVisible() {
    final Urn set = VersionSetFixture.versionSet("vertex");
    final VersionSetFixture fixture = new VersionSetFixture();
    final Urn[] members = new Urn[120];
    for (int i = 120; i >= 1; i--) {
      final Urn member = VersionSetFixture.dataset(String.format("vertex-v%03d", i));
      members[120 - i] = member;
      final String sortId = String.format("%03d", i);
      if (i == 120) {
        fixture.stored(member, VersionSetFixture.version(set, sortId, true));
      } else if (i > 60) {
        fixture.stored(
            member, VersionSetFixture.version(set, sortId, false), VersionSetFixture.hidden());
      } else {
        fixture.stored(member, VersionSetFixture.version(set, sortId, false));
      }
    }
    final Urn v120 = members[0];
    final Urn v60 = members[60];
    fixture.stored(set, VersionSetFixture.classicSet(v120)).indexed(set, members);

    final List<ChangeMCP> results = fixture.lifecycleSideEffect(List.of(hide(v120)));

    assertEquals(latestWritten(results, set), v60);
    assertEquals(VersionSetFixture.flagWritten(results, v60), Boolean.TRUE);
    assertEquals(VersionSetFixture.flagWritten(results, v120), Boolean.FALSE);
  }

  @Test
  public void testBatchHidesLatestAndNext_pointsAtThird() {
    final List<ChangeMCP> results = churn().lifecycleSideEffect(List.of(hide(C3), hide(C2)));

    assertEquals(latestWritten(results, CHURN), C1);
    assertEquals(VersionSetFixture.flagWritten(results, C1), Boolean.TRUE);
    assertEquals(VersionSetFixture.flagWritten(results, C3), Boolean.FALSE);
    assertNotEquals(VersionSetFixture.flagWritten(results, C2), Boolean.TRUE);
  }

  @Test
  public void testBatchSoftDeletesLatestAndNext_pointsAtThird() {
    final List<ChangeMCP> results =
        churn().lifecycleSideEffect(List.of(softDelete(C3), softDelete(C2)));

    assertEquals(latestWritten(results, CHURN), C1);
    assertEquals(VersionSetFixture.flagWritten(results, C1), Boolean.TRUE);
    assertEquals(VersionSetFixture.flagWritten(results, C3), Boolean.FALSE);
    assertNotEquals(VersionSetFixture.flagWritten(results, C2), Boolean.TRUE);
  }

  @Test
  public void testBatchSpanningTwoSets_decidesEachOnce() {
    final Urn fraud = VersionSetFixture.versionSet("fraud");
    final Urn f1 = VersionSetFixture.dataset("fraud-f1");
    final Urn f2 = VersionSetFixture.dataset("fraud-f2");
    final VersionSetFixture fixture =
        churn()
            .stored(fraud, VersionSetFixture.classicSet(f2))
            .stored(f2, VersionSetFixture.version(fraud, "2", true))
            .stored(f1, VersionSetFixture.version(fraud, "1", false))
            .indexed(fraud, f2, f1);

    final List<ChangeMCP> results = fixture.lifecycleSideEffect(List.of(hide(C3), hide(f2)));

    assertEquals(latestWritten(results, CHURN), C2);
    assertEquals(latestWritten(results, fraud), f1);
    assertEquals(VersionSetFixture.flagWritten(results, C2), Boolean.TRUE);
    assertEquals(VersionSetFixture.flagWritten(results, f1), Boolean.TRUE);
  }

  @Test
  public void testOnlyVisibleMemberGoesHidden_pointsAtFirstMember() {
    // v3 is a hidden draft above the latest v2; v1 is hidden too.
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(CHURN, VersionSetFixture.classicSet(C2))
            .stored(C3, VersionSetFixture.version(CHURN, "3", false), VersionSetFixture.hidden())
            .stored(C2, VersionSetFixture.version(CHURN, "2", true))
            .stored(C1, VersionSetFixture.version(CHURN, "1", false), VersionSetFixture.hidden())
            .indexed(CHURN, C3, C2, C1);

    final List<ChangeMCP> results = fixture.lifecycleSideEffect(List.of(hide(C2)));

    assertEquals(latestWritten(results, CHURN), C3);
    assertEquals(VersionSetFixture.flagWritten(results, C2), Boolean.FALSE);
    assertNotEquals(VersionSetFixture.flagWritten(results, C3), Boolean.TRUE);
    assertNotEquals(VersionSetFixture.flagWritten(results, C1), Boolean.TRUE);
  }

  @Test
  public void testStageLookupFails_writeFails() {
    final VersionSetFixture fixture = churn();
    assertThrows(
        RuntimeException.class,
        () ->
            fixture.lifecycleSideEffect(
                List.of(
                    VersionSetFixture.statusWrite(
                        C3, VersionSetFixture.inStage(VersionSetFixture.UNREADABLE_STAGE), null))));
  }

  @Test
  public void testMemberStatusReadFails_writeFails() {
    final VersionSetFixture fixture = churn().unreadable(C2);
    assertThrows(
        RuntimeException.class, () -> fixture.lifecycleSideEffect(List.of(softDelete(C3))));
  }

  @Test
  public void testVisibilityUnchanged_noSetRead() {
    final VersionSetFixture fixture =
        churn().stored(C3, new Status().setLifecycleStage(VersionSetFixture.VISIBLE_STAGE));

    final List<ChangeMCP> results =
        fixture.lifecycleSideEffect(
            List.of(
                VersionSetFixture.statusWrite(
                    C3,
                    VersionSetFixture.inStage(VersionSetFixture.STAGE_WITHOUT_SETTINGS),
                    VersionSetFixture.inStage(VersionSetFixture.VISIBLE_STAGE))));

    // The versionProperties read comes first (so unversioned entities resolve no stage); the
    // stages then show nothing changed, so the set is neither read nor searched.
    assertTrue(results.isEmpty());
    assertEquals(fixture.scrolls(), 0);
    assertEquals(fixture.reads(VERSION_PROPERTIES_ASPECT_NAME), List.of(C3));
    assertTrue(fixture.reads(VERSION_SET_PROPERTIES_ASPECT_NAME).isEmpty(), "no set read");
  }

  @Test
  public void testSoftDeleteAndRestoreOnNonVersionedEntity_noOp() {
    final Urn plain = VersionSetFixture.dataset("plain");
    final VersionSetFixture fixture = new VersionSetFixture();
    assertTrue(fixture.lifecycleSideEffect(List.of(softDelete(plain))).isEmpty());
    assertTrue(fixture.lifecycleSideEffect(List.of(restore(plain))).isEmpty());
    assertEquals(fixture.scrolls(), 0);
  }

  private static final String STAGE_INFO = "lifecycleStageTypeInfo";

  @Test
  public void testSoftDeleteRestoreAndStageOfTypeWithoutVersioning_readNothing() {
    // A chart can't have versionProperties: its status writes cost no read at all.
    final Urn chart = UrnUtils.getUrn("urn:li:chart:(looker,c1)");
    final VersionSetFixture fixture = new VersionSetFixture();

    assertTrue(fixture.lifecycleSideEffect(List.of(softDelete(chart))).isEmpty());
    assertTrue(fixture.lifecycleSideEffect(List.of(restore(chart))).isEmpty());
    assertTrue(
        fixture
            .lifecycleSideEffect(
                List.of(
                    VersionSetFixture.statusWrite(
                        chart,
                        new Status().setRemoved(true).setLifecycleStage(HIDDEN_STAGE_URN),
                        new Status().setLifecycleStage(VISIBLE_STAGE_URN))))
            .isEmpty());

    assertTrue(
        fixture.reads(VERSION_PROPERTIES_ASPECT_NAME).isEmpty(),
        "read " + fixture.reads(VERSION_PROPERTIES_ASPECT_NAME));
    assertTrue(fixture.reads(STAGE_INFO).isEmpty(), "read " + fixture.reads(STAGE_INFO));
    assertEquals(fixture.scrolls(), 0);
  }

  @Test
  public void testStageChangeOfUnversionedDataset_readsNoStage() {
    // A dataset can be versioned, so its versionProperties are read (one batched read); it has
    // none, so the stages are never resolved.
    final Urn plain = VersionSetFixture.dataset("plain");
    final VersionSetFixture fixture = new VersionSetFixture();

    assertTrue(
        fixture
            .lifecycleSideEffect(
                List.of(
                    VersionSetFixture.statusWrite(
                        plain,
                        VersionSetFixture.inStage(HIDDEN_STAGE_URN),
                        VersionSetFixture.inStage(VISIBLE_STAGE_URN))))
            .isEmpty());

    assertEquals(fixture.reads(VERSION_PROPERTIES_ASPECT_NAME), List.of(plain));
    assertTrue(fixture.reads(STAGE_INFO).isEmpty(), "read " + fixture.reads(STAGE_INFO));
    assertEquals(fixture.scrolls(), 0);
  }

  // ---------------------------------------------------------------------------
  // HEAD sets: soft delete and restore of snapshots
  // ---------------------------------------------------------------------------

  private static final Urn ORDERS = VersionSetFixture.versionSet("orders");
  private static final Urn ORDERS_HEAD = VersionSetFixture.dataset("orders");
  private static final Urn S1 = VersionSetFixture.dataset("orders-s1");
  private static final Urn S2 = VersionSetFixture.dataset("orders-s2");

  private static VersionProperties snapshotVp(String label, String sortId, boolean latest) {
    return VersionSetFixture.snapshot(ORDERS, label, sortId).setIsLatest(latest);
  }

  /** "orders": HEAD, snapshots S1 and S2; S2 latest. */
  private static VersionSetFixture orders(Urn latest) {
    return new VersionSetFixture()
        .stored(ORDERS, VersionSetFixture.headSet(ORDERS_HEAD, latest))
        .stored(ORDERS_HEAD, VersionSetFixture.head(ORDERS))
        .indexed(ORDERS, ORDERS_HEAD, S2, S1);
  }

  @Test
  public void testHeadSet_softDeleteLatestSnapshot_promotesNextSnapshot() {
    final VersionSetFixture fixture =
        orders(S2).stored(S2, snapshotVp("2", "C", true)).stored(S1, snapshotVp("1", "B", false));

    final List<ChangeMCP> results = fixture.lifecycleSideEffect(List.of(softDelete(S2)));

    final MCPItem setWrite = onlySetWrite(results, ORDERS);
    final VersionSetProperties written = setWrite.getAspect(VersionSetProperties.class);
    assertEquals(written.getLatest(), S1);
    assertTrue(setWrite.getHeader(HTTP_HEADER_IF_VERSION_MATCH).isPresent());
    assertEquals(written.getHead(), ORDERS_HEAD);
    assertEquals(written.getUrnKeyField(), "name");
    assertEquals(written.getLastServerLabel(), Long.valueOf(1L));
    assertEquals(VersionSetFixture.flagWritten(results, S1), Boolean.TRUE);
    assertEquals(VersionSetFixture.flagWritten(results, S2), Boolean.FALSE);
    assertTrue(
        VersionSnapshotMarker.isSnapshotWrite(
            S1, VersionSetFixture.versionWrites(results, S1).get(0).getSystemMetadata()));
    assertTrue(
        VersionSnapshotMarker.isSnapshotWrite(
            S2, VersionSetFixture.versionWrites(results, S2).get(0).getSystemMetadata()));
    assertTrue(VersionSetFixture.versionWrites(results, ORDERS_HEAD).isEmpty());
  }

  @Test
  public void testHeadSet_softDeleteOnlyVisibleSnapshot_pointerStays() {
    final VersionSetFixture fixture =
        orders(S2)
            .stored(S2, snapshotVp("2", "C", true))
            .stored(S1, snapshotVp("1", "B", false), removed());

    final List<ChangeMCP> results = fixture.lifecycleSideEffect(List.of(softDelete(S2)));

    assertTrue(VersionSetFixture.setWrites(results, ORDERS).isEmpty(), "latest stays on S2");
    assertEquals(VersionSetFixture.flagWritten(results, S2), Boolean.FALSE);
    assertTrue(VersionSetFixture.versionWrites(results, ORDERS_HEAD).isEmpty());
  }

  @Test
  public void testHeadSet_softDeleteHead_noOp() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(ORDERS, VersionSetFixture.headSet(ORDERS_HEAD, S2))
            .stored(ORDERS_HEAD, VersionSetFixture.head(ORDERS).setIsLatest(true))
            .stored(S2, snapshotVp("2", "C", true))
            .stored(S1, snapshotVp("1", "B", false))
            .indexed(ORDERS, ORDERS_HEAD, S2, S1);

    assertTrue(fixture.lifecycleSideEffect(List.of(softDelete(ORDERS_HEAD))).isEmpty());
  }

  @Test
  public void testHeadSet_restoreSnapshot_repromotes() {
    final VersionSetFixture fixture =
        orders(S1)
            .stored(S2, snapshotVp("2", "C", false), removed())
            .stored(S1, snapshotVp("1", "B", true));

    final List<ChangeMCP> results = fixture.lifecycleSideEffect(List.of(restore(S2)));

    assertEquals(latestWritten(results, ORDERS), S2);
    assertTrue(onlySetWrite(results, ORDERS).getHeader(HTTP_HEADER_IF_VERSION_MATCH).isPresent());
    assertEquals(VersionSetFixture.flagWritten(results, S2), Boolean.TRUE);
    assertEquals(VersionSetFixture.flagWritten(results, S1), Boolean.FALSE);
  }

  // ---------------------------------------------------------------------------
  // Rollback restoring a status
  // ---------------------------------------------------------------------------

  @Test
  public void testRollbackRestoreOfStatusThatHidesLatestMovesLatest() {
    // v3 published, v4 draft. Run D published v4 (latest moved to v4), run E re-sent every
    // version. Rolling back run D restores v4's Draft status, which only run D had written.
    final Urn set = VersionSetFixture.versionSet("rollback-status");
    final Urn v3 = VersionSetFixture.dataset("term-v3");
    final Urn v4 = VersionSetFixture.dataset("term-v4");
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(set, VersionSetFixture.classicSet(v4))
            .stored(v4, VersionSetFixture.hidden())
            .stored(v4, VersionSetFixture.version(set, "4", true), VersionSetFixture.runId("run-C"))
            .stored(v3, VersionSetFixture.version(set, "3", false))
            .indexed(set, v4, v3);
    final LifecycleVersionSideEffect sideEffect = new LifecycleVersionSideEffect();
    sideEffect.setConfig(TEST_PLUGIN_CONFIG);

    final List<MCPItem> resends =
        sideEffect
            .postMCPSideEffect(
                VersionSetFixture.rollbackContext(),
                List.of(
                    VersionSetFixture.changeLog(
                        v4,
                        STATUS_ASPECT_NAME,
                        ChangeType.UPSERT,
                        VersionSetFixture.hidden(),
                        new Status(),
                        VersionSetFixture.runId("run-C"))),
                fixture.context())
            .collect(Collectors.toList());

    assertEquals(resends.size(), 1);
    final MCPItem resend = resends.get(0);
    assertEquals(resend.getUrn(), v4);
    assertEquals(resend.getAspectName(), VERSION_PROPERTIES_ASPECT_NAME);
    assertFalse(resend.getAspect(VersionProperties.class).hasIsLatest());
    assertEquals(resend.getSystemMetadata().getRunId(), "run-C");

    // The re-send then goes through the latest rule like any versionProperties write.
    final List<ChangeMCP> decided =
        fixture.versionPropertiesSideEffect(
            List.of(
                VersionSetFixture.versionWrite(
                    v4,
                    resend.getAspect(VersionProperties.class),
                    VersionSetFixture.version(set, "4", true))));
    assertEquals(VersionSetFixture.setWrites(decided, set).size(), 1);
    assertEquals(
        VersionSetFixture.setWrites(decided, set)
            .get(0)
            .getAspect(VersionSetProperties.class)
            .getLatest(),
        v3);
    assertEquals(VersionSetFixture.flagWritten(decided, v3), Boolean.TRUE);
    assertEquals(VersionSetFixture.flagWritten(decided, v4), Boolean.FALSE);
  }

  @Test
  public void testStatusChangesOutsideARollbackAreNotResentAfterCommit() {
    final Urn set = VersionSetFixture.versionSet("no-rollback-status");
    final Urn v4 = VersionSetFixture.dataset("term-v4");
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(set, VersionSetFixture.classicSet(v4))
            .stored(v4, VersionSetFixture.version(set, "4", true));
    final LifecycleVersionSideEffect sideEffect = new LifecycleVersionSideEffect();
    sideEffect.setConfig(TEST_PLUGIN_CONFIG);

    assertEquals(
        sideEffect
            .postMCPSideEffect(
                io.datahubproject.test.metadata.context.TestOperationContexts
                    .systemContextNoSearchAuthorization(),
                List.of(
                    VersionSetFixture.changeLog(
                        v4,
                        STATUS_ASPECT_NAME,
                        ChangeType.UPSERT,
                        VersionSetFixture.hidden(),
                        new Status(),
                        VersionSetFixture.runId("run-C"))),
                fixture.context())
            .count(),
        0L);
  }

  private List<MCPItem> afterRollback(VersionSetFixture fixture, MCLItem... changeLogs) {
    final LifecycleVersionSideEffect sideEffect = new LifecycleVersionSideEffect();
    sideEffect.setConfig(TEST_PLUGIN_CONFIG);
    return sideEffect
        .postMCPSideEffect(
            VersionSetFixture.rollbackContext(), List.of(changeLogs), fixture.context())
        .collect(Collectors.toList());
  }

  @Test
  public void testRollbackResendIsBuiltFromTheVersionPropertiesRowItself() {
    // Run A wrote v's status; run B wrote its status and linked it (versionProperties). Rolling
    // back B restores A's status first. The re-send must stay owned by run B and apply only to
    // the row it was read from: skipped once B's versionProperties are rolled back, failed when a
    // newer write replaced them.
    final Urn set = VersionSetFixture.versionSet("rollback-row");
    final Urn v = VersionSetFixture.dataset("rollback-row-v");
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(set, VersionSetFixture.classicSet(v))
            .stored(
                v,
                VersionSetFixture.version(set, "b", true),
                VersionSetFixture.runId("run-B").setVersion("3"));
    final List<MCPItem> resends =
        afterRollback(
            fixture,
            VersionSetFixture.changeLog(
                v,
                STATUS_ASPECT_NAME,
                ChangeType.UPSERT,
                new Status().setRemoved(true),
                new Status(),
                VersionSetFixture.runId("run-A")));

    assertEquals(resends.size(), 1);
    final MCPItem resend = resends.get(0);
    assertEquals(resend.getSystemMetadata().getRunId(), "run-B");
    assertEquals(resend.getHeader(HTTP_HEADER_IF_VERSION_MATCH).orElse(null), "3");
    assertEquals(resend.getHeader(MCPItem.HTTP_HEADER_IF_MATCH).orElse(null), MCPItem.IF_MATCH_ANY);
    assertTrue(resend.requiresExistingAspect());
  }

  @Test
  public void testRollbackRestoreOfAnUnchangedStatusReadsNothing() {
    final Urn set = VersionSetFixture.versionSet("rollback-same");
    final Urn v = VersionSetFixture.dataset("rollback-same-v");
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(set, VersionSetFixture.classicSet(v))
            .stored(v, VersionSetFixture.version(set, "b", true));
    final List<MCPItem> resends =
        afterRollback(
            fixture,
            VersionSetFixture.changeLog(
                v,
                STATUS_ASPECT_NAME,
                ChangeType.UPSERT,
                new Status().setRemoved(false),
                new Status(),
                VersionSetFixture.runId("run-A")),
            VersionSetFixture.changeLog(
                VersionSetFixture.dataset("rollback-unversioned"),
                STATUS_ASPECT_NAME,
                ChangeType.UPSERT,
                new Status(),
                new Status(),
                VersionSetFixture.runId("run-A")));

    assertTrue(resends.isEmpty());
    assertTrue(
        fixture.reads(VERSION_PROPERTIES_ASPECT_NAME).isEmpty(),
        "read " + fixture.reads(VERSION_PROPERTIES_ASPECT_NAME));
  }

  @Test
  public void testRollbackRestoreOfAStatusOfAnUnversionableEntityReadsNothing() {
    final Urn chart = UrnUtils.getUrn("urn:li:chart:(looker,rollback)");
    final VersionSetFixture fixture = new VersionSetFixture();
    assertTrue(
        afterRollback(
                fixture,
                VersionSetFixture.changeLog(
                    chart,
                    STATUS_ASPECT_NAME,
                    ChangeType.UPSERT,
                    new Status().setRemoved(true),
                    new Status(),
                    VersionSetFixture.runId("run-A")))
            .isEmpty());
    assertTrue(fixture.reads(VERSION_PROPERTIES_ASPECT_NAME).isEmpty());
  }
}
