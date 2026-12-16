package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.GLOBAL_TAGS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.TagAssociationArray;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.ebean.batch.MCLItemImpl;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.test.metadata.aspect.MockAspectRetriever;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.metadata.context.RetrieverContext;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class VersionSetSideEffectTest {
  private static final TestEntityRegistry TEST_REGISTRY = new TestEntityRegistry();
  private static final Urn TEST_VERSION_SET_URN =
      UrnUtils.getUrn("urn:li:versionSet:(123456,dataset)");
  private static final Urn PREVIOUS_LATEST_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,SampleHiveDataset,PROD)");
  private static final Urn NEW_LATEST_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,SampleHiveDatasetV2,PROD)");

  private static final AspectPluginConfig TEST_PLUGIN_CONFIG =
      AspectPluginConfig.builder()
          .className(VersionSetSideEffect.class.getName())
          .enabled(true)
          .supportedOperations(
              List.of("CREATE", "PATCH", "CREATE_ENTITY", "UPSERT", "DELETE", "RESTATE"))
          .supportedEntityAspectNames(
              List.of(
                  AspectPluginConfig.EntityAspectName.builder()
                      .aspectName(VERSION_SET_PROPERTIES_ASPECT_NAME)
                      .entityName(VERSION_SET_ENTITY_NAME)
                      .build()))
          .build();

  private MockAspectRetriever mockAspectRetriever;
  private RetrieverContext retrieverContext;
  private VersionSetSideEffect sideEffect;
  private OperationFingerprint mockOpContext;

  @BeforeMethod
  public void setup() {
    mockOpContext = mock(OperationFingerprint.class);
    GraphRetriever graphRetriever = mock(GraphRetriever.class);
    VersionProperties existingProperties =
        new VersionProperties()
            .setVersionSet(TEST_VERSION_SET_URN)
            .setIsLatest(false)
            .setSortId("AAAAAAAA")
            .setVersion(new VersionTag().setVersionTag("123"));
    VersionProperties previousLatestProperties =
        new VersionProperties()
            .setVersionSet(TEST_VERSION_SET_URN)
            .setIsLatest(true)
            .setSortId("AAAAAAAB")
            .setVersion(new VersionTag().setVersionTag("123"));
    Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(NEW_LATEST_URN, Collections.singletonList(existingProperties));
    data.put(PREVIOUS_LATEST_URN, Collections.singletonList(previousLatestProperties));
    mockAspectRetriever = new MockAspectRetriever(data);
    mockAspectRetriever.setEntityRegistry(TEST_REGISTRY);

    retrieverContext =
        RetrieverContext.builder()
            .searchRetriever(mock(SearchRetriever.class))
            .aspectRetriever(mockAspectRetriever)
            .graphRetriever(graphRetriever)
            .build();

    sideEffect = new VersionSetSideEffect();
    sideEffect.setConfig(TEST_PLUGIN_CONFIG);
  }

  @Test
  public void testUpdateLatestVersion() {
    // Create previous version set properties with different latest
    VersionSetProperties previousProperties = new VersionSetProperties();
    previousProperties.setLatest(PREVIOUS_LATEST_URN);
    previousProperties.setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB);

    // Create new version set properties
    VersionSetProperties newProperties = new VersionSetProperties();
    newProperties.setLatest(NEW_LATEST_URN);
    newProperties.setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB);

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(VERSION_SET_ENTITY_NAME);

    SystemAspect prevData = mock(SystemAspect.class);
    when(prevData.getRecordTemplate()).thenReturn(previousProperties);
    // Create change item
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(TEST_VERSION_SET_URN)
            .aspectName(VERSION_SET_PROPERTIES_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(VERSION_SET_PROPERTIES_ASPECT_NAME))
            .recordTemplate(newProperties)
            .previousSystemAspect(prevData)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    // Run side effect
    List<MCPItem> sideEffectResults =
        sideEffect
            .applyMCPSideEffect(
                mockOpContext, Collections.singletonList(changeItem), retrieverContext)
            .collect(Collectors.toList());

    // Verify results
    assertEquals(sideEffectResults.size(), 2, "Expected two patch operations");

    // Verify patch for previous latest version
    MCPItem patched = sideEffectResults.get(0);
    assertEquals(patched.getUrn(), PREVIOUS_LATEST_URN);
    VersionProperties versionProperties = patched.getAspect(VersionProperties.class);
    assertEquals(versionProperties.isIsLatest(), false);

    MCPItem patched2 = sideEffectResults.get(1);
    assertEquals(patched2.getUrn(), NEW_LATEST_URN);
    VersionProperties versionProperties2 = patched2.getAspect(VersionProperties.class);
    assertEquals(versionProperties2.isIsLatest(), true);
  }

  @Test
  public void testNoChangesWhenLatestRemainsSame() {
    // Create version set properties with same latest
    VersionSetProperties previousProperties = new VersionSetProperties();
    previousProperties.setLatest(NEW_LATEST_URN);
    previousProperties.setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB);

    VersionSetProperties newProperties = new VersionSetProperties();
    newProperties.setLatest(NEW_LATEST_URN);
    newProperties.setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB);

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(VERSION_SET_ENTITY_NAME);

    // Create change item
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(TEST_VERSION_SET_URN)
            .aspectName(VERSION_SET_PROPERTIES_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(VERSION_SET_PROPERTIES_ASPECT_NAME))
            .recordTemplate(newProperties)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    // Run side effect
    List<MCPItem> sideEffectResults =
        sideEffect
            .applyMCPSideEffect(
                mockOpContext, Collections.singletonList(changeItem), retrieverContext)
            .collect(Collectors.toList());

    // Verify results - should still get one patch to set isLatest=true on current latest
    assertEquals(sideEffectResults.size(), 1, "Expected one patch operation");

    // Verify patch operation
    MCPItem patched = sideEffectResults.get(0);
    assertEquals(patched.getUrn(), NEW_LATEST_URN);
    VersionProperties versionProperties = patched.getAspect(VersionProperties.class);
    assertEquals(versionProperties.isIsLatest(), true);
  }

  @Test
  public void testNoChangesForNonVersionSetProperties() {
    // Create some other type of aspect change
    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(PREVIOUS_LATEST_URN)
            .aspectName(GLOBAL_TAGS_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(GLOBAL_TAGS_ASPECT_NAME))
            .recordTemplate(new GlobalTags().setTags(new TagAssociationArray()))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    MCLItemImpl mclItem =
        MCLItemImpl.builder().build(changeItem, null, null, retrieverContext.getAspectRetriever());

    // Run side effect
    List<MCPItem> sideEffectResults =
        sideEffect
            .postMCPSideEffect(mockOpContext, Collections.singletonList(mclItem), retrieverContext)
            .collect(Collectors.toList());

    // Verify no changes for non-version set properties aspects
    assertEquals(
        sideEffectResults.size(), 0, "Expected no changes for non-version set properties aspect");
  }

  private static final Urn HEAD_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,SampleHiveDatasetHead,PROD)");

  private static VersionProperties snapshotProperties(String label, String sortId, boolean latest) {
    return new VersionProperties()
        .setVersionSet(TEST_VERSION_SET_URN)
        .setIsLatest(latest)
        .setIsSnapshot(true)
        .setSortId(sortId)
        .setVersion(new VersionTag().setVersionTag(label));
  }

  private List<MCPItem> applyLatestChange(
      Map<Urn, List<RecordTemplate>> data,
      VersionSetProperties previous,
      VersionSetProperties proposed,
      SystemMetadata systemMetadata) {
    final MockAspectRetriever aspectRetriever = new MockAspectRetriever(data);
    aspectRetriever.setEntityRegistry(TEST_REGISTRY);
    final RetrieverContext context =
        RetrieverContext.builder()
            .searchRetriever(mock(SearchRetriever.class))
            .aspectRetriever(aspectRetriever)
            .graphRetriever(mock(GraphRetriever.class))
            .build();
    final SystemAspect prevData = mock(SystemAspect.class);
    when(prevData.getRecordTemplate()).thenReturn(previous);
    final EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(VERSION_SET_ENTITY_NAME);
    final ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(TEST_VERSION_SET_URN)
            .aspectName(VERSION_SET_PROPERTIES_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(VERSION_SET_PROPERTIES_ASPECT_NAME))
            .recordTemplate(proposed)
            .previousSystemAspect(prevData)
            .systemMetadata(systemMetadata)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(aspectRetriever);
    return sideEffect
        .applyMCPSideEffect(mockOpContext, Collections.singletonList(changeItem), context)
        .collect(Collectors.toList());
  }

  private static VersionSetProperties setWithoutHead(Urn latest) {
    return new VersionSetProperties()
        .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
        .setLatest(latest);
  }

  private static VersionSetProperties snapshotSet(Urn latest) {
    return new VersionSetProperties()
        .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
        .setHead(HEAD_URN)
        .setLatest(latest);
  }

  @Test
  public void testHeadIsNeverDemotedWhenFirstSnapshotBecomesLatest() {
    // No snapshot yet: latest names HEAD, which must not be patched.
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(HEAD_URN, List.of(headProperties()));
    data.put(NEW_LATEST_URN, List.of(snapshotProperties("1", "AAAAAAAA", false)));

    final List<MCPItem> results =
        applyLatestChange(data, snapshotSet(HEAD_URN), snapshotSet(NEW_LATEST_URN), null);

    assertEquals(results.size(), 1);
    assertEquals(results.get(0).getUrn(), NEW_LATEST_URN);
    assertTrue(results.get(0).getAspect(VersionProperties.class).isIsLatest());
  }

  @Test
  public void testLatestEqualToHeadChangesNothing() {
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(HEAD_URN, List.of(headProperties()));
    data.put(PREVIOUS_LATEST_URN, List.of(snapshotProperties("1", "AAAAAAAA", true)));

    final List<MCPItem> results =
        applyLatestChange(data, snapshotSet(PREVIOUS_LATEST_URN), snapshotSet(HEAD_URN), null);

    assertTrue(
        results.stream().noneMatch(i -> i.getUrn().equals(HEAD_URN)),
        "HEAD must never get an isLatest write");
    assertEquals(results.size(), 1);
    assertFalse(results.get(0).getAspect(VersionProperties.class).isIsLatest());
  }

  @Test
  public void testVersionLabelledHeadInSetWithoutHeadIsPromotedLikeAnyVersion() {
    // Labels are free text in sets without snapshots: a version labelled HEAD there is ordinary.
    // When it becomes latest (for example after the latest version is unlinked), it gets
    // isLatest=true and the old latest is demoted, so the set stays visible in default search.
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(PREVIOUS_LATEST_URN, List.of(ordinaryProperties("2", "AAAAAAAB", true)));
    data.put(HEAD_URN, List.of(headProperties().setIsLatest(false)));

    final List<MCPItem> results =
        applyLatestChange(
            data, setWithoutHead(PREVIOUS_LATEST_URN), setWithoutHead(HEAD_URN), null);

    final Map<Urn, Boolean> isLatestByUrn =
        results.stream()
            .collect(
                Collectors.toMap(
                    MCPItem::getUrn, i -> i.getAspect(VersionProperties.class).isIsLatest()));
    assertEquals(isLatestByUrn, Map.of(HEAD_URN, true, PREVIOUS_LATEST_URN, false));
  }

  @Test
  public void testIsLatestMovesBetweenSnapshotsAndKeepsEachSnapshotMarked() {
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(PREVIOUS_LATEST_URN, List.of(snapshotProperties("1", "AAAAAAAA", true)));
    data.put(NEW_LATEST_URN, List.of(snapshotProperties("2", "AAAAAAAB", false)));
    // A marker naming another URN must not leak onto the rows this side effect writes.
    final SystemMetadata triggerMetadata =
        VersionSnapshotMarker.mark(
            new SystemMetadata(), UrnUtils.getUrn("urn:li:versionSet:(other,dataset)"));

    final List<MCPItem> results =
        applyLatestChange(
            data, snapshotSet(PREVIOUS_LATEST_URN), snapshotSet(NEW_LATEST_URN), triggerMetadata);

    assertEquals(results.size(), 2);
    for (MCPItem item : results) {
      final boolean demoted = item.getUrn().equals(PREVIOUS_LATEST_URN);
      assertEquals(item.getAspect(VersionProperties.class).isIsLatest(), Boolean.valueOf(!demoted));
      assertTrue(
          VersionSnapshotMarker.isSnapshotRow(item),
          "a snapshot target keeps its own marker so its row stays marked");
    }
  }

  @Test
  public void testForeignMarkerIsNotCopiedOntoNonSnapshotTargets() {
    final SystemMetadata triggerMetadata =
        VersionSnapshotMarker.mark(new SystemMetadata(), NEW_LATEST_URN);

    final List<MCPItem> results =
        applyLatestChange(
            new HashMap<>(
                Map.of(
                    PREVIOUS_LATEST_URN,
                    List.<RecordTemplate>of(
                        new VersionProperties()
                            .setVersionSet(TEST_VERSION_SET_URN)
                            .setIsLatest(true)
                            .setSortId("AAAAAAAA")
                            .setVersion(new VersionTag().setVersionTag("1"))),
                    NEW_LATEST_URN,
                    List.<RecordTemplate>of(
                        new VersionProperties()
                            .setVersionSet(TEST_VERSION_SET_URN)
                            .setIsLatest(false)
                            .setSortId("AAAAAAAB")
                            .setVersion(new VersionTag().setVersionTag("2"))))),
            new VersionSetProperties()
                .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
                .setLatest(PREVIOUS_LATEST_URN),
            new VersionSetProperties()
                .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
                .setLatest(NEW_LATEST_URN),
            triggerMetadata);

    assertEquals(results.size(), 2);
    for (MCPItem item : results) {
      assertNull(
          item.getSystemMetadata().getProperties() == null
              ? null
              : item.getSystemMetadata()
                  .getProperties()
                  .get(VersionSnapshotMarker.SYSTEM_METADATA_KEY));
    }
  }

  @Test
  public void testNewLatestWithoutAFlagIsPromoted() {
    // A version with no isLatest at all is shown by default search but is not marked latest;
    // pointing the set at it must write isLatest=true.
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(PREVIOUS_LATEST_URN, List.of(ordinaryProperties("1", "AAAAAAAA", true)));
    data.put(
        NEW_LATEST_URN,
        List.of(
            new VersionProperties()
                .setVersionSet(TEST_VERSION_SET_URN)
                .setSortId("AAAAAAAB")
                .setVersion(new VersionTag().setVersionTag("2"))));

    final List<MCPItem> results =
        applyLatestChange(
            data, setWithoutHead(PREVIOUS_LATEST_URN), setWithoutHead(NEW_LATEST_URN), null);

    final Map<Urn, Boolean> isLatestByUrn =
        results.stream()
            .collect(
                Collectors.toMap(
                    MCPItem::getUrn, i -> i.getAspect(VersionProperties.class).isIsLatest()));
    assertEquals(isLatestByUrn, Map.of(NEW_LATEST_URN, true, PREVIOUS_LATEST_URN, false));
  }

  @Test
  public void testPreviousLatestAlreadyNotLatestIsNotDemotedAgain() {
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(PREVIOUS_LATEST_URN, List.of(ordinaryProperties("1", "AAAAAAAA", false)));
    data.put(NEW_LATEST_URN, List.of(ordinaryProperties("2", "AAAAAAAB", false)));

    final List<MCPItem> results =
        applyLatestChange(
            data, setWithoutHead(PREVIOUS_LATEST_URN), setWithoutHead(NEW_LATEST_URN), null);

    assertEquals(results.size(), 1);
    assertEquals(results.get(0).getUrn(), NEW_LATEST_URN);
    assertTrue(results.get(0).getAspect(VersionProperties.class).isIsLatest());
  }

  @Test
  public void testNewLatestHidden_flaggedFalse() {
    // The repair after a hard delete names a soft-deleted version when nothing visible is left;
    // the previous latest's versionProperties are gone with it.
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(
        NEW_LATEST_URN,
        List.of(
            new VersionProperties()
                .setVersionSet(TEST_VERSION_SET_URN)
                .setSortId("AAAAAAAB")
                .setVersion(new VersionTag().setVersionTag("2")),
            new com.linkedin.common.Status().setRemoved(true)));

    final List<MCPItem> results =
        applyLatestChange(
            data, setWithoutHead(PREVIOUS_LATEST_URN), setWithoutHead(NEW_LATEST_URN), null);

    assertEquals(results.size(), 1, results.toString());
    assertEquals(results.get(0).getUrn(), NEW_LATEST_URN);
    assertFalse(results.get(0).getAspect(VersionProperties.class).isIsLatest());
  }

  @Test
  public void testNewLatestHiddenAlreadyFalse_noWrite() {
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(
        NEW_LATEST_URN,
        List.of(
            ordinaryProperties("2", "AAAAAAAB", false),
            new com.linkedin.common.Status().setRemoved(true)));

    assertTrue(
        applyLatestChange(
                data, setWithoutHead(PREVIOUS_LATEST_URN), setWithoutHead(NEW_LATEST_URN), null)
            .isEmpty());
  }

  @Test
  public void testNewLatestVisible_flaggedTrue() {
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(NEW_LATEST_URN, List.of(ordinaryProperties("2", "AAAAAAAB", false)));

    final List<MCPItem> results =
        applyLatestChange(
            data, setWithoutHead(PREVIOUS_LATEST_URN), setWithoutHead(NEW_LATEST_URN), null);

    assertEquals(results.size(), 1);
    assertEquals(results.get(0).getUrn(), NEW_LATEST_URN);
    assertTrue(results.get(0).getAspect(VersionProperties.class).isIsLatest());
  }

  private static VersionProperties ordinaryProperties(String label, String sortId, boolean latest) {
    return new VersionProperties()
        .setVersionSet(TEST_VERSION_SET_URN)
        .setIsLatest(latest)
        .setSortId(sortId)
        .setVersion(new VersionTag().setVersionTag(label));
  }

  private static VersionProperties headProperties() {
    return new VersionProperties()
        .setVersionSet(TEST_VERSION_SET_URN)
        .setSortId("AAAAAAAA")
        .setVersion(new VersionTag().setVersionTag("HEAD"));
  }
}
