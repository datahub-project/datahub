package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;
import static com.linkedin.metadata.search.elasticsearch.index.entity.v2.V2LegacySettingsBuilder.*;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.*;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.Status;
import com.linkedin.common.TagAssociationArray;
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
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.ValidationSubType;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.ebean.batch.MCLItemImpl;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotWriters;
import com.linkedin.metadata.key.VersionSetKey;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.test.metadata.aspect.MockAspectRetriever;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class VersionPropertiesSideEffectTest {
  private static final TestEntityRegistry TEST_REGISTRY = new TestEntityRegistry();

  // Standard version set with a single entity in it, `PREVIOUS_LATEST_URN`
  private static final Urn HAS_SET_PROPERTIES_VERSION_SET_URN =
      UrnUtils.getUrn("urn:li:versionSet:(has-properties,dataset)");

  // Version set urn with a VersionSetKey but no VersionSetProperties
  private static final Urn MISSING_SET_PROPERTIES_VERSION_SET_URN =
      UrnUtils.getUrn("urn:li:versionSet:(missing-properties,mlModel)");

  // Version set urn that does not exist
  private static final Urn NON_EXISTENT_VERSION_SET_URN =
      UrnUtils.getUrn("urn:li:versionSet:(does-not-exist,dataset)");

  // Its latest urn does not have a version properties aspect
  private static final Urn INVALID_VERSION_SET_URN =
      UrnUtils.getUrn("urn:li:versionSet:(invalid-properties,dataset)");

  private static final Urn PREVIOUS_LATEST_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,previous,PROD)");
  private static final Urn MISSING_VERSION_PROPERTIES_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,invalid,PROD)");
  private static final Urn ENTITY_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,entity,PROD)");
  private static final Urn ML_MODEL_URN =
      UrnUtils.getUrn("urn:li:mlModel:(urn:li:dataPlatform:mlflow,model,PROD)");

  // Entity in a hidden lifecycle stage — used as the NEW incoming entity in the hidden-stage test
  private static final Urn HIDDEN_STAGE_ENTITY_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,hidden-entity,PROD)");
  private static final Urn HIDDEN_LIFECYCLE_STAGE_URN =
      UrnUtils.getUrn("urn:li:lifecycleStageType:ARCHIVED");
  private static final Urn NON_HIDDEN_LIFECYCLE_STAGE_URN =
      UrnUtils.getUrn("urn:li:lifecycleStageType:DRAFT");

  // Version set used for the hidden-stage guard test.
  // Its latest points to PREVIOUS_LATEST_URN (sortId "abc"), so the incoming
  // HIDDEN_STAGE_ENTITY_URN (sortId "zzz") would normally become the new latest.
  private static final Urn HIDDEN_STAGE_VERSION_SET_URN =
      UrnUtils.getUrn("urn:li:versionSet:(hidden-stage-set,dataset)");

  private static final AspectPluginConfig TEST_PLUGIN_CONFIG =
      AspectPluginConfig.builder()
          .className(VersionSetSideEffect.class.getName())
          .enabled(true)
          .supportedOperations(
              List.of("CREATE", "PATCH", "CREATE_ENTITY", "UPSERT", "DELETE", "RESTATE"))
          .supportedEntityAspectNames(
              List.of(
                  AspectPluginConfig.EntityAspectName.builder()
                      .entityName(ALL)
                      .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
                      .build()))
          .build();

  private MockAspectRetriever mockAspectRetriever;
  private RetrieverContext retrieverContext;
  private VersionPropertiesSideEffect sideEffect;
  private OperationFingerprint mockOpContext;

  @BeforeMethod
  public void setup() {
    mockOpContext = mock(OperationFingerprint.class);
    VersionProperties previousLatestVersionProperties =
        new VersionProperties()
            .setVersionSet(HAS_SET_PROPERTIES_VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v1"))
            .setSortId("abc");
    VersionSetProperties existingVersionSetProperties =
        new VersionSetProperties()
            .setLatest(PREVIOUS_LATEST_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING);
    VersionSetProperties invalidVersionSetProperties =
        new VersionSetProperties()
            .setLatest(MISSING_VERSION_PROPERTIES_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING);
    VersionSetKey existingVersionSetKey =
        new VersionSetKey().setId("missing-properties-exists").setEntityType(DATASET_ENTITY_NAME);

    // Version set for the hidden-stage guard test: latest = PREVIOUS_LATEST_URN (sortId "abc"),
    // so an incoming entity with sortId "zzz" would normally become the new latest.
    VersionSetProperties hiddenStageVersionSetProperties =
        new VersionSetProperties()
            .setLatest(PREVIOUS_LATEST_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING);

    // HIDDEN_STAGE_ENTITY_URN is in a hidden lifecycle stage (hideInSearch=true)
    Status hiddenEntityStatus = new Status().setLifecycleStage(HIDDEN_LIFECYCLE_STAGE_URN);
    LifecycleStageTypeInfo hiddenStageInfo =
        new LifecycleStageTypeInfo()
            .setSettings(new LifecycleStageSettings().setHideInSearch(true));

    // NON_HIDDEN_LIFECYCLE_STAGE_URN: hideInSearch=false (normal visibility)
    LifecycleStageTypeInfo nonHiddenStageInfo =
        new LifecycleStageTypeInfo()
            .setSettings(new LifecycleStageSettings().setHideInSearch(false));

    Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(PREVIOUS_LATEST_URN, List.of(previousLatestVersionProperties));
    data.put(HAS_SET_PROPERTIES_VERSION_SET_URN, List.of(existingVersionSetProperties));
    data.put(MISSING_SET_PROPERTIES_VERSION_SET_URN, List.of(existingVersionSetKey));
    data.put(INVALID_VERSION_SET_URN, List.of(invalidVersionSetProperties));
    data.put(HIDDEN_STAGE_VERSION_SET_URN, List.of(hiddenStageVersionSetProperties));
    data.put(HIDDEN_STAGE_ENTITY_URN, List.of(hiddenEntityStatus));
    data.put(HIDDEN_LIFECYCLE_STAGE_URN, List.of(hiddenStageInfo));
    data.put(NON_HIDDEN_LIFECYCLE_STAGE_URN, List.of(nonHiddenStageInfo));
    mockAspectRetriever = new MockAspectRetriever(data);
    mockAspectRetriever.setEntityRegistry(TEST_REGISTRY);

    retrieverContext =
        RetrieverContext.builder()
            .searchRetriever(mock(SearchRetriever.class))
            .aspectRetriever(mockAspectRetriever)
            .graphRetriever(mock(GraphRetriever.class))
            .build();

    sideEffect = new VersionPropertiesSideEffect();
    sideEffect.setConfig(TEST_PLUGIN_CONFIG);
  }

  @Test
  public void testCreateVersionSet() {
    // Create version set if it does not exist
    VersionProperties properties =
        new VersionProperties()
            .setVersionSet(NON_EXISTENT_VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("version"))
            .setSortId("abc");

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_URN)
            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(VERSION_PROPERTIES_ASPECT_NAME))
            .recordTemplate(properties)
            .previousSystemAspect(mock(SystemAspect.class))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    // Run side effect
    List<MCPItem> sideEffectResults =
        sideEffect
            .applyMCPSideEffect(
                mockOpContext, Collections.singletonList(changeItem), retrieverContext)
            .collect(Collectors.toList());

    // Verify results: key and set properties; isLatest=true is set on the entity's own write
    assertEquals(sideEffectResults.size(), 2, "Expected two mcps: key, set properties");

    MCPItem keyMCP = sideEffectResults.get(0);
    assertEquals(keyMCP.getUrn(), NON_EXISTENT_VERSION_SET_URN);
    VersionSetKey versionSetKey = keyMCP.getAspect(VersionSetKey.class);
    assertNotNull(versionSetKey);
    assertEquals(versionSetKey.getId(), "does-not-exist");
    assertEquals(versionSetKey.getEntityType(), DATASET_ENTITY_NAME);

    MCPItem setPropertiesMCP = sideEffectResults.get(1);
    assertEquals(setPropertiesMCP.getUrn(), NON_EXISTENT_VERSION_SET_URN);
    VersionSetProperties versionSetProperties =
        setPropertiesMCP.getAspect(VersionSetProperties.class);
    assertNotNull(versionSetProperties);
    assertEquals(versionSetProperties.getLatest(), ENTITY_URN);
    assertEquals(versionSetProperties.getVersioningScheme(), VersioningScheme.LEXICOGRAPHIC_STRING);

    // isLatest=true is set on the incoming write itself: one write for the entity.
    assertTrue(changeItem.getAspect(VersionProperties.class).isIsLatest());
  }

  @Test
  public void testUpdateLatest() {
    // Upsert version set properties with new latest; update old latest version properties
    VersionProperties properties =
        new VersionProperties()
            .setVersionSet(HAS_SET_PROPERTIES_VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("version"))
            .setSortId("bbb");

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_URN)
            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(VERSION_PROPERTIES_ASPECT_NAME))
            .recordTemplate(properties)
            .previousSystemAspect(mock(SystemAspect.class))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    // Run side effect
    List<MCPItem> sideEffectResults =
        sideEffect
            .applyMCPSideEffect(
                mockOpContext, Collections.singletonList(changeItem), retrieverContext)
            .collect(Collectors.toList());

    // Verify results: set properties and the old latest's flag; the new entity's isLatest=true is
    // set on its own write
    assertEquals(
        sideEffectResults.size(), 2, "Expected two mcps: set properties and old latest's flag");

    MCPItem setPropertiesMCP = sideEffectResults.get(0);
    assertEquals(setPropertiesMCP.getUrn(), HAS_SET_PROPERTIES_VERSION_SET_URN);
    VersionSetProperties versionSetProperties =
        setPropertiesMCP.getAspect(VersionSetProperties.class);
    assertNotNull(versionSetProperties);
    assertEquals(versionSetProperties.getLatest(), ENTITY_URN);
    assertEquals(versionSetProperties.getVersioningScheme(), VersioningScheme.LEXICOGRAPHIC_STRING);

    MCPItem oldLatestMCP = sideEffectResults.get(1);
    assertEquals(oldLatestMCP.getUrn(), PREVIOUS_LATEST_URN);
    VersionProperties oldLatestVersionProperties = oldLatestMCP.getAspect(VersionProperties.class);
    assertNotNull(oldLatestVersionProperties);
    assertFalse(oldLatestVersionProperties.isIsLatest());

    assertTrue(changeItem.getAspect(VersionProperties.class).isIsLatest());
  }

  @Test
  public void testNotNewLatest() {
    // Do nothing if not changing latest
    VersionProperties properties =
        new VersionProperties()
            .setVersionSet(HAS_SET_PROPERTIES_VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("version"))
            .setSortId("aaa");

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_URN)
            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(VERSION_PROPERTIES_ASPECT_NAME))
            .recordTemplate(properties)
            .previousSystemAspect(mock(SystemAspect.class))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    // Run side effect
    List<MCPItem> sideEffectResults =
        sideEffect
            .applyMCPSideEffect(
                mockOpContext, Collections.singletonList(changeItem), retrieverContext)
            .collect(Collectors.toList());

    // A version linked below latest is written explicitly not latest, so default search hides it.
    // The flag is set on the write itself; nothing else is written.
    assertEquals(properties.isIsLatest(), Boolean.FALSE, "the write itself carries isLatest=false");
    assertEquals(sideEffectResults.size(), 0, "Expected no second write");
  }

  @Test
  public void testCreateVersionSetKeyExists() {
    // Create version set properties if entity exists but properties aspect does not
    VersionProperties properties =
        new VersionProperties()
            .setVersionSet(MISSING_SET_PROPERTIES_VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("version"))
            .setSortId("abc");

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(ML_MODEL_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ML_MODEL_URN)
            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(VERSION_PROPERTIES_ASPECT_NAME))
            .recordTemplate(properties)
            .previousSystemAspect(mock(SystemAspect.class))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    // Run side effect
    List<MCPItem> sideEffectResults =
        sideEffect
            .applyMCPSideEffect(
                mockOpContext, Collections.singletonList(changeItem), retrieverContext)
            .collect(Collectors.toList());

    // Verify results: key and set properties; isLatest=true is set on the entity's own write
    assertEquals(sideEffectResults.size(), 2, "Expected two mcps: key, set properties");

    MCPItem keyMCP = sideEffectResults.get(0);
    assertEquals(keyMCP.getUrn(), MISSING_SET_PROPERTIES_VERSION_SET_URN);
    VersionSetKey versionSetKey = keyMCP.getAspect(VersionSetKey.class);
    assertNotNull(versionSetKey);
    assertEquals(versionSetKey.getId(), "missing-properties");
    assertEquals(versionSetKey.getEntityType(), ML_MODEL_ENTITY_NAME);

    MCPItem setPropertiesMCP = sideEffectResults.get(1);
    assertEquals(setPropertiesMCP.getUrn(), MISSING_SET_PROPERTIES_VERSION_SET_URN);
    VersionSetProperties versionSetProperties =
        setPropertiesMCP.getAspect(VersionSetProperties.class);
    assertNotNull(versionSetProperties);
    assertEquals(versionSetProperties.getLatest(), ML_MODEL_URN);
    assertEquals(versionSetProperties.getVersioningScheme(), VersioningScheme.LEXICOGRAPHIC_STRING);

    assertTrue(changeItem.getAspect(VersionProperties.class).isIsLatest());
  }

  @Test
  public void testUpdateLatestInvalidPreviousLatest() {
    // Upsert version set properties with new latest; update old latest version properties
    VersionProperties properties =
        new VersionProperties()
            .setVersionSet(INVALID_VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("version"))
            .setSortId("bbb");

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_URN)
            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(VERSION_PROPERTIES_ASPECT_NAME))
            .recordTemplate(properties)
            .previousSystemAspect(mock(SystemAspect.class))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    // Run side effect
    List<MCPItem> sideEffectResults =
        sideEffect
            .applyMCPSideEffect(
                mockOpContext, Collections.singletonList(changeItem), retrieverContext)
            .collect(Collectors.toList());

    // Verify results: set properties; isLatest=true is set on the entity's own write
    assertEquals(sideEffectResults.size(), 1, "Expected one mcp: set properties");

    MCPItem setPropertiesMCP = sideEffectResults.get(0);
    assertEquals(setPropertiesMCP.getUrn(), INVALID_VERSION_SET_URN);
    VersionSetProperties versionSetProperties =
        setPropertiesMCP.getAspect(VersionSetProperties.class);
    assertEquals(versionSetProperties.getLatest(), ENTITY_URN);
    assertEquals(versionSetProperties.getVersioningScheme(), VersioningScheme.LEXICOGRAPHIC_STRING);

    assertTrue(changeItem.getAspect(VersionProperties.class).isIsLatest());
  }

  @Test
  public void testNoChangesForNonVersionSetProperties() {
    // Create some other type of aspect change
    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(MISSING_VERSION_PROPERTIES_URN)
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

  @Test
  public void testRetryOfACreateVersionSetSetsTheSameFlagOnTheWrite() {
    VersionProperties properties =
        new VersionProperties()
            .setVersionSet(NON_EXISTENT_VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v1"))
            .setSortId("abc");

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_URN)
            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(VERSION_PROPERTIES_ASPECT_NAME))
            .recordTemplate(properties)
            .previousSystemAspect(mock(SystemAspect.class))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    // First pass (initial transaction attempt)
    sideEffect
        .applyMCPSideEffect(mockOpContext, Collections.singletonList(changeItem), retrieverContext)
        .collect(Collectors.toList());

    // The decided flag is set on the incoming write. A retry reuses the item without validating
    // it again as a proposal (which would reject isLatest from a caller).
    assertEquals(properties.isIsLatest(), Boolean.TRUE);

    // Second pass (simulated transaction retry) — same items, same flag, no second write
    List<MCPItem> retryResults =
        sideEffect
            .applyMCPSideEffect(
                mockOpContext, Collections.singletonList(changeItem), retrieverContext)
            .collect(Collectors.toList());

    assertEquals(retryResults.size(), 2, "Retry must produce the same two MCPs");
    assertTrue(retryResults.stream().noneMatch(item -> item.getUrn().equals(ENTITY_URN)));
    assertEquals(properties.isIsLatest(), Boolean.TRUE);
  }

  @Test
  public void testEntityInHiddenLifecycleStageIsNotPromotedToLatest() {
    // HIDDEN_STAGE_VERSION_SET_URN currently points to PREVIOUS_LATEST_URN (sortId "abc").
    // HIDDEN_STAGE_ENTITY_URN proposes with sortId "zzz" — normally the new latest,
    // but it has a Status whose lifecycle stage has hideInSearch=true, so the guard fires
    // and prevents promotion.
    VersionProperties properties =
        new VersionProperties()
            .setVersionSet(HIDDEN_STAGE_VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v2"))
            .setSortId("zzz");

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(HIDDEN_STAGE_ENTITY_URN)
            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(VERSION_PROPERTIES_ASPECT_NAME))
            .recordTemplate(properties)
            .previousSystemAspect(mock(SystemAspect.class))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    List<MCPItem> sideEffectResults =
        sideEffect
            .applyMCPSideEffect(
                mock(OperationFingerprint.class),
                Collections.singletonList(changeItem),
                retrieverContext)
            .collect(Collectors.toList());

    // It is written explicitly not latest (on its own write), and no version is flagged latest.
    // (The set's stored latest is a version of another set, so the set is repaired to name its
    // only member.)
    assertTrue(
        sideEffectResults.stream()
            .noneMatch(i -> VERSION_PROPERTIES_ASPECT_NAME.equals(i.getAspectName())),
        "Entity in a hidden lifecycle stage must not be promoted");
    assertEquals(properties.isIsLatest(), Boolean.FALSE);
  }

  @Test
  public void testEntityInNonHiddenLifecycleStageIsPromotedNormally() {
    // ENTITY_URN has a Status pointing to NON_HIDDEN_LIFECYCLE_STAGE_URN (hideInSearch=false).
    // It should still be promoted when it has a higher sortId than the current latest.
    // Build a local retriever that adds a Status for ENTITY_URN on top of the standard data.
    Map<Urn, List<RecordTemplate>> extraData = new HashMap<>();
    extraData.put(
        PREVIOUS_LATEST_URN,
        List.of(
            new VersionProperties()
                .setVersionSet(HAS_SET_PROPERTIES_VERSION_SET_URN)
                .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
                .setVersion(new VersionTag().setVersionTag("v1"))
                .setSortId("abc")));
    extraData.put(
        HAS_SET_PROPERTIES_VERSION_SET_URN,
        List.of(
            new VersionSetProperties()
                .setLatest(PREVIOUS_LATEST_URN)
                .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)));
    extraData.put(
        ENTITY_URN, List.of(new Status().setLifecycleStage(NON_HIDDEN_LIFECYCLE_STAGE_URN)));
    extraData.put(
        NON_HIDDEN_LIFECYCLE_STAGE_URN,
        List.of(
            new LifecycleStageTypeInfo()
                .setSettings(new LifecycleStageSettings().setHideInSearch(false))));

    MockAspectRetriever localRetriever = new MockAspectRetriever(extraData);
    localRetriever.setEntityRegistry(TEST_REGISTRY);
    RetrieverContext localContext =
        RetrieverContext.builder()
            .searchRetriever(mock(SearchRetriever.class))
            .aspectRetriever(localRetriever)
            .graphRetriever(mock(GraphRetriever.class))
            .build();

    VersionProperties properties =
        new VersionProperties()
            .setVersionSet(HAS_SET_PROPERTIES_VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v2"))
            .setSortId("zzz");

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_URN)
            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(VERSION_PROPERTIES_ASPECT_NAME))
            .recordTemplate(properties)
            .previousSystemAspect(mock(SystemAspect.class))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(localRetriever);

    List<MCPItem> sideEffectResults =
        sideEffect
            .applyMCPSideEffect(
                mock(OperationFingerprint.class),
                Collections.singletonList(changeItem),
                localContext)
            .collect(Collectors.toList());

    assertEquals(
        sideEffectResults.size(),
        2,
        "Entity in a non-hidden lifecycle stage should still be promoted normally");

    assertTrue(changeItem.getAspect(VersionProperties.class).isIsLatest());
  }

  @Test
  public void testRetryOfAnUpdateLatestSetsTheSameFlagOnTheWrite() {
    VersionProperties properties =
        new VersionProperties()
            .setVersionSet(HAS_SET_PROPERTIES_VERSION_SET_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag("v2"))
            .setSortId("bbb");

    EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    ChangeItemImpl changeItem =
        ChangeItemImpl.builder()
            .urn(ENTITY_URN)
            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
            .entitySpec(entitySpec)
            .aspectSpec(entitySpec.getAspectSpec(VERSION_PROPERTIES_ASPECT_NAME))
            .recordTemplate(properties)
            .previousSystemAspect(mock(SystemAspect.class))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    // First pass
    sideEffect
        .applyMCPSideEffect(mockOpContext, Collections.singletonList(changeItem), retrieverContext)
        .collect(Collectors.toList());

    assertEquals(properties.isIsLatest(), Boolean.TRUE);

    // Second pass (simulated retry) — same flag on the write, no second write
    List<MCPItem> retryResults =
        sideEffect
            .applyMCPSideEffect(
                mockOpContext, Collections.singletonList(changeItem), retrieverContext)
            .collect(Collectors.toList());

    assertEquals(retryResults.size(), 2, "Retry must produce the same two MCPs");
    assertTrue(retryResults.stream().noneMatch(item -> item.getUrn().equals(ENTITY_URN)));
    assertEquals(properties.isIsLatest(), Boolean.TRUE);
  }

  private static final Urn SNAPSHOT_SET_URN = UrnUtils.getUrn("urn:li:versionSet:(snap,dataset)");
  private static final Urn HEAD_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,head,PROD)");
  private static final Urn SNAPSHOT_1_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,snapshot1,PROD)");
  private static final Urn SNAPSHOT_2_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,snapshot2,PROD)");

  private static VersionProperties headProperties() {
    return new VersionProperties()
        .setVersionSet(SNAPSHOT_SET_URN)
        .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
        .setVersion(new VersionTag().setVersionTag("HEAD"))
        .setSortId("AAAAAAAA");
  }

  private static VersionProperties snapshotProperties(String label, String sortId) {
    return new VersionProperties()
        .setVersionSet(SNAPSHOT_SET_URN)
        .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
        .setVersion(new VersionTag().setVersionTag(label))
        .setSortId(sortId)
        .setIsSnapshot(true);
  }

  private static SystemMetadata markedFor(Urn snapshot) {
    final SystemMetadata systemMetadata = new SystemMetadata();
    VersionSnapshotMarker.mark(systemMetadata, snapshot);
    final StringMap properties = new StringMap(systemMetadata.getProperties());
    properties.put(VersionSnapshotMarker.NAMING_HINT_KEY, "name");
    systemMetadata.setProperties(properties);
    return systemMetadata;
  }

  /** What the snapshot create call puts on the first snapshot's versionProperties item. */
  private static SystemMetadata firstSnapshotOf(Urn snapshot) {
    final SystemMetadata systemMetadata = markedFor(snapshot);
    final StringMap properties = new StringMap(systemMetadata.getProperties());
    properties.put(VersionSnapshotMarker.HEAD_KEY, HEAD_URN.toString());
    systemMetadata.setProperties(properties);
    return systemMetadata;
  }

  private List<MCPItem> applyTo(
      Map<Urn, List<RecordTemplate>> data, List<ChangeItemImpl> triggers) {
    return applyTo(mockOpContext, data, triggers);
  }

  private List<MCPItem> applyTo(
      OperationFingerprint fingerprint,
      Map<Urn, List<RecordTemplate>> data,
      List<ChangeItemImpl> triggers) {
    final MockAspectRetriever aspectRetriever = new MockAspectRetriever(data);
    aspectRetriever.setEntityRegistry(TEST_REGISTRY);
    final RetrieverContext context =
        RetrieverContext.builder()
            .searchRetriever(mock(SearchRetriever.class))
            .aspectRetriever(aspectRetriever)
            .graphRetriever(mock(GraphRetriever.class))
            .build();
    // What the batch writes: the side effect's items, then the triggers that now carry a flag.
    final List<MCPItem> results =
        sideEffect
            .applyMCPSideEffect(fingerprint, List.copyOf(triggers), context)
            .collect(Collectors.toList());
    triggers.stream()
        .filter(t -> t.getAspect(VersionProperties.class).hasIsLatest())
        .forEach(results::add);
    return results;
  }

  private ChangeItemImpl versionPropertiesItem(
      Urn urn, VersionProperties properties, SystemMetadata systemMetadata) {
    final EntitySpec entitySpec = TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    final MockAspectRetriever aspectRetriever = new MockAspectRetriever(new HashMap<>());
    aspectRetriever.setEntityRegistry(TEST_REGISTRY);
    return ChangeItemImpl.builder()
        .urn(urn)
        .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
        .entitySpec(entitySpec)
        .aspectSpec(entitySpec.getAspectSpec(VERSION_PROPERTIES_ASPECT_NAME))
        .recordTemplate(properties)
        .previousSystemAspect(mock(SystemAspect.class))
        .systemMetadata(systemMetadata)
        .auditStamp(AuditStampUtils.createDefaultAuditStamp())
        .build(aspectRetriever);
  }

  private static VersionSetProperties storedSnapshotSet(Urn latest) {
    return new VersionSetProperties()
        .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
        .setHead(HEAD_URN)
        .setUrnKeyField("name")
        .setLastServerLabel(1L)
        .setLatest(latest)
        .setCustomProperties(new StringMap(Map.of("owner", "team-a")));
  }

  @Test
  public void testHeadNeverBecomesLatest() {
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(SNAPSHOT_SET_URN, List.of(storedSnapshotSet(SNAPSHOT_1_URN)));
    data.put(SNAPSHOT_1_URN, List.of(snapshotProperties("1", "AAAAAAAA")));

    assertEquals(
        applyTo(data, List.of(versionPropertiesItem(HEAD_URN, headProperties(), null))).size(), 0);
  }

  @Test
  public void testHeadInTheFirstSnapshotBatchCreatesNoSet() {
    // The set doesn't exist yet: the snapshot service's own HEAD-labelled item is HEAD.
    final OperationFingerprint snapshotService =
        VersionSnapshotWriters.markExempt(
            TestOperationContexts.systemContextNoSearchAuthorization(), "test-writer");

    assertEquals(
        applyTo(
                snapshotService,
                new HashMap<>(),
                List.of(versionPropertiesItem(HEAD_URN, headProperties(), null)))
            .size(),
        0);
  }

  @Test
  public void testVersionLabelledHeadByACallerIsAnOrdinaryVersion() {
    // Outside the snapshot service a HEAD label means nothing: the version creates its set.
    final List<MCPItem> results =
        applyTo(new HashMap<>(), List.of(versionPropertiesItem(HEAD_URN, headProperties(), null)));

    assertTrue(
        results.stream()
            .anyMatch(i -> VERSION_SET_PROPERTIES_ASPECT_NAME.equals(i.getAspectName())));
  }

  @Test
  public void testSnapshotAdvancesSetKeepingServerManagedFieldsAndMovesIsLatest() {
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(SNAPSHOT_SET_URN, List.of(storedSnapshotSet(SNAPSHOT_1_URN)));
    data.put(SNAPSHOT_1_URN, List.of(snapshotProperties("1", "AAAAAAAA").setIsLatest(true)));

    final List<MCPItem> results =
        applyTo(
            data,
            List.of(
                versionPropertiesItem(
                    SNAPSHOT_2_URN,
                    snapshotProperties("2", "AAAAAAAB"),
                    markedFor(SNAPSHOT_2_URN))));

    final MCPItem setWrite =
        results.stream().filter(i -> i.getUrn().equals(SNAPSHOT_SET_URN)).findFirst().get();
    final VersionSetProperties written = setWrite.getAspect(VersionSetProperties.class);
    assertEquals(written.getLatest(), SNAPSHOT_2_URN);
    assertEquals(written.getHead(), HEAD_URN);
    assertEquals(written.getUrnKeyField(), "name");
    assertEquals(written.getLastServerLabel(), Long.valueOf(2L));
    assertEquals(written.getCustomProperties().get("owner"), "team-a");
    assertFalse(
        VersionSnapshotMarker.hasMarker(setWrite.getSystemMetadata()),
        "the set row is not a snapshot row and must not carry the trigger's marker");
    assertTrue(
        setWrite.getSystemMetadata().getProperties() == null
            || !setWrite
                .getSystemMetadata()
                .getProperties()
                .containsKey(VersionSnapshotMarker.NAMING_HINT_KEY));

    final MCPItem demoted =
        results.stream().filter(i -> i.getUrn().equals(SNAPSHOT_1_URN)).findFirst().get();
    assertFalse(demoted.getAspect(VersionProperties.class).isIsLatest());
    assertTrue(VersionSnapshotMarker.isSnapshotRow(demoted));
    final MCPItem promoted =
        results.stream().filter(i -> i.getUrn().equals(SNAPSHOT_2_URN)).findFirst().get();
    assertTrue(promoted.getAspect(VersionProperties.class).isIsLatest());
    assertTrue(results.stream().noneMatch(i -> i.getUrn().equals(HEAD_URN)));
  }

  @Test
  public void testSnapshotLinkedBelowLatestIsWrittenNotLatest() {
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(SNAPSHOT_SET_URN, List.of(storedSnapshotSet(SNAPSHOT_2_URN)));
    data.put(SNAPSHOT_2_URN, List.of(snapshotProperties("2", "AAAAAAAB").setIsLatest(true)));

    final List<MCPItem> results =
        applyTo(
            data,
            List.of(
                versionPropertiesItem(
                    SNAPSHOT_1_URN,
                    snapshotProperties("1", "AAAAAAAA"),
                    markedFor(SNAPSHOT_1_URN))));

    final MCPItem written =
        results.stream().filter(i -> i.getUrn().equals(SNAPSHOT_1_URN)).findFirst().get();
    assertEquals(written.getAspect(VersionProperties.class).isIsLatest(), Boolean.FALSE);
    assertTrue(results.stream().noneMatch(i -> i.getUrn().equals(SNAPSHOT_SET_URN)));
  }

  /** Data where snapshot 2 (sortId AAAAAAAB) is the set's latest. */
  private static Map<Urn, List<RecordTemplate>> latestIsSnapshot2() {
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(SNAPSHOT_SET_URN, List.of(storedSnapshotSet(SNAPSHOT_2_URN)));
    data.put(SNAPSHOT_2_URN, List.of(snapshotProperties("2", "AAAAAAAB").setIsLatest(true)));
    return data;
  }

  /** The create service's write of a new snapshot's versionProperties (no stored row). */
  private ChangeItemImpl newSnapshotRow(Urn snapshot, String sortId) {
    final ChangeItemImpl item =
        versionPropertiesItem(snapshot, snapshotProperties("1", sortId), markedFor(snapshot));
    item.setPreviousSystemAspect(null);
    return item;
  }

  private static OperationFingerprint writer(String name) {
    return VersionSnapshotWriters.markExempt(
        TestOperationContexts.systemContextNoSearchAuthorization(), name);
  }

  @Test
  public void testCreateOvertakenByAHigherOrEqualSortIdFailsAsPrecondition() {
    // The create checked its sortId against latest before copying HEAD; another create committed
    // snapshot 2 since. Below or equal to it, this create must fail instead of committing.
    for (String sortId : List.of("AAAAAAAA", "AAAAAAAB")) {
      final ValidationException e =
          expectThrows(
              ValidationException.class,
              () ->
                  applyTo(
                      writer(VersionSnapshotWriters.CREATE_SNAPSHOT_WRITER),
                      latestIsSnapshot2(),
                      List.of(newSnapshotRow(SNAPSHOT_1_URN, sortId))));
      assertTrue(
          e.getValidationExceptionCollection()
              .getSubTypes()
              .contains(ValidationSubType.PRECONDITION),
          sortId);
    }
  }

  /** A create's new row above snapshot 2 whose request expected {@code checkedLatest}. */
  private ChangeItemImpl newSnapshotRowExpecting(Urn checkedLatest) {
    final ChangeItemImpl item = newSnapshotRow(SNAPSHOT_1_URN, "AAAAAAAC");
    item.getSystemMetadata()
        .getProperties()
        .put(VersionSnapshotMarker.EXPECTED_LATEST_KEY, checkedLatest.toString());
    return item;
  }

  @Test
  public void testCreateExpectingAnOlderLatestFailsAsPrecondition() {
    // The request expected HEAD (no snapshot yet) when it was checked; snapshot 2 committed since.
    // Its higher sortId would make it latest, so only the carried expectation can stop it.
    final ValidationException e =
        expectThrows(
            ValidationException.class,
            () ->
                applyTo(
                    writer(VersionSnapshotWriters.CREATE_SNAPSHOT_WRITER),
                    latestIsSnapshot2(),
                    List.of(newSnapshotRowExpecting(HEAD_URN))));
    assertTrue(
        e.getValidationExceptionCollection()
            .getSubTypes()
            .contains(ValidationSubType.PRECONDITION));
  }

  @Test
  public void testCreateExpectingHeadMatchesASetWithNoSnapshotYet() {
    // The set exists with latest == HEAD; the create read it that way and expected HEAD.
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(SNAPSHOT_SET_URN, List.of(storedSnapshotSet(HEAD_URN)));
    data.put(HEAD_URN, List.of(headProperties()));

    final List<MCPItem> results =
        applyTo(
            writer(VersionSnapshotWriters.CREATE_SNAPSHOT_WRITER),
            data,
            List.of(newSnapshotRowExpecting(HEAD_URN)));

    assertTrue(
        results.stream()
            .anyMatch(
                i ->
                    i.getUrn().equals(SNAPSHOT_SET_URN)
                        && SNAPSHOT_1_URN.equals(
                            i.getAspect(VersionSetProperties.class).getLatest())),
        results.toString());
  }

  @Test
  public void testCreateExpectingTheCurrentLatestBecomesLatest() {
    final List<MCPItem> results =
        applyTo(
            writer(VersionSnapshotWriters.CREATE_SNAPSHOT_WRITER),
            latestIsSnapshot2(),
            List.of(newSnapshotRowExpecting(SNAPSHOT_2_URN)));

    assertTrue(
        results.stream()
            .anyMatch(
                i ->
                    i.getUrn().equals(SNAPSHOT_SET_URN)
                        && SNAPSHOT_1_URN.equals(
                            i.getAspect(VersionSetProperties.class).getLatest())),
        results.toString());
  }

  private static void assertWrittenNotLatest(List<MCPItem> results) {
    final MCPItem written =
        results.stream().filter(i -> i.getUrn().equals(SNAPSHOT_1_URN)).findFirst().orElseThrow();
    assertEquals(written.getAspect(VersionProperties.class).isIsLatest(), Boolean.FALSE);
  }

  @Test
  public void testOtherSnapshotWritesBelowLatestStillCommitNotLatest() {
    // Another exempt writer's new row is not a create.
    assertWrittenNotLatest(
        applyTo(
            writer("test-writer"),
            latestIsSnapshot2(),
            List.of(newSnapshotRow(SNAPSHOT_1_URN, "AAAAAAAA"))));
    // Nor is the create writer's write to a snapshot row that already exists.
    assertWrittenNotLatest(
        applyTo(
            writer(VersionSnapshotWriters.CREATE_SNAPSHOT_WRITER),
            latestIsSnapshot2(),
            List.of(
                versionPropertiesItem(
                    SNAPSHOT_1_URN,
                    snapshotProperties("1", "AAAAAAAA"),
                    markedFor(SNAPSHOT_1_URN)))));
  }

  @Test
  public void testFirstSnapshotAfterHeadOnlyKeepsHeadUntouched() {
    // The set exists with latest == HEAD (no snapshot yet).
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(SNAPSHOT_SET_URN, List.of(storedSnapshotSet(HEAD_URN)));
    data.put(HEAD_URN, List.of(headProperties()));

    final List<MCPItem> results =
        applyTo(
            data,
            List.of(
                versionPropertiesItem(
                    SNAPSHOT_1_URN,
                    snapshotProperties("2", "AAAAAAAB"),
                    markedFor(SNAPSHOT_1_URN))));

    assertTrue(results.stream().noneMatch(i -> i.getUrn().equals(HEAD_URN)));
    assertEquals(
        results.stream()
            .filter(i -> i.getUrn().equals(SNAPSHOT_SET_URN))
            .findFirst()
            .get()
            .getAspect(VersionSetProperties.class)
            .getLatest(),
        SNAPSHOT_1_URN);
  }

  @Test
  public void testFirstSnapshotCreatesSetWithHeadAndNamingRuleOnSetRowsOnly() {
    // The snapshot item alone, as when side effects run per item: HEAD comes from its metadata.
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    final List<MCPItem> results =
        applyTo(
            data,
            List.of(
                versionPropertiesItem(
                    SNAPSHOT_1_URN,
                    snapshotProperties("1", "AAAAAAAA"),
                    firstSnapshotOf(SNAPSHOT_1_URN))));

    final VersionSetProperties created =
        results.stream()
            .filter(i -> i.getUrn().equals(SNAPSHOT_SET_URN))
            .filter(i -> VERSION_SET_PROPERTIES_ASPECT_NAME.equals(i.getAspectName()))
            .findFirst()
            .get()
            .getAspect(VersionSetProperties.class);
    assertEquals(created.getHead(), HEAD_URN);
    assertEquals(created.getLatest(), SNAPSHOT_1_URN);
    assertEquals(created.getUrnKeyField(), "name");
    assertEquals(created.getLastServerLabel(), Long.valueOf(1L));
    results.stream()
        .filter(i -> i.getUrn().equals(SNAPSHOT_SET_URN))
        .forEach(
            i -> {
              assertFalse(VersionSnapshotMarker.hasMarker(i.getSystemMetadata()));
              assertNull(VersionSnapshotMarker.headOf(i.getSystemMetadata()));
            });
  }

  @Test
  public void testSnapshotWithoutAHeadFailsLoudly() {
    assertThrows(
        IllegalStateException.class,
        () ->
            applyTo(
                new HashMap<>(),
                List.of(
                    versionPropertiesItem(
                        SNAPSHOT_1_URN,
                        snapshotProperties("1", "AAAAAAAA"),
                        markedFor(SNAPSHOT_1_URN)))));
  }

  @Test
  public void testSetWritesCarryTheirPreconditions() {
    final Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(SNAPSHOT_SET_URN, List.of(storedSnapshotSet(HEAD_URN)));
    data.put(HEAD_URN, List.of(headProperties()));
    final MCPItem advance =
        applyTo(
                data,
                List.of(
                    versionPropertiesItem(
                        SNAPSHOT_1_URN,
                        snapshotProperties("2", "AAAAAAAB"),
                        markedFor(SNAPSHOT_1_URN))))
            .stream()
            .filter(i -> i.getUrn().equals(SNAPSHOT_SET_URN))
            .findFirst()
            .get();
    assertEquals(
        ((ChangeMCP) advance).getHeader(HTTP_HEADER_IF_VERSION_MATCH).orElse(null),
        "1",
        "advancing a set matches the stored version");

    final MCPItem regular =
        applyTo(
                data,
                List.of(
                    versionPropertiesItem(
                        SNAPSHOT_2_URN,
                        snapshotProperties("2", "AAAAAAAB").setIsSnapshot(false),
                        null)))
            .stream()
            .filter(i -> i.getUrn().equals(SNAPSHOT_SET_URN))
            .findFirst()
            .get();
    assertEquals(
        ((ChangeMCP) regular).getHeader(HTTP_HEADER_IF_VERSION_MATCH).orElse(null),
        "1",
        "a regular version advancing a HEAD set also matches the stored version");

    final MCPItem create =
        applyTo(
                new HashMap<>(),
                List.of(
                    versionPropertiesItem(
                        SNAPSHOT_1_URN,
                        snapshotProperties("1", "AAAAAAAA"),
                        firstSnapshotOf(SNAPSHOT_1_URN))))
            .stream()
            .filter(i -> VERSION_SET_PROPERTIES_ASPECT_NAME.equals(i.getAspectName()))
            .findFirst()
            .get();
    assertEquals(
        ((ChangeMCP) create).getHeader(HTTP_HEADER_IF_VERSION_MATCH).orElse(null),
        ConditionalWriteValidator.UNVERSIONED_ASPECT_VERSION,
        "a first snapshot creates the set create-only");
  }

  // ---------------------------------------------------------------------------
  // Rollback: re-check a restored version's set after commit
  // ---------------------------------------------------------------------------

  private static final Urn ROLLBACK_SET = VersionSetFixture.versionSet("rollback");
  private static final Urn RB_V1 = VersionSetFixture.dataset("rb-v1");
  private static final Urn RB_V2 = VersionSetFixture.dataset("rb-v2");
  private static final Urn RB_V3 = VersionSetFixture.dataset("rb-v3");

  private List<MCPItem> afterCommit(
      OperationFingerprint ctx, VersionSetFixture fixture, MCLItem... changeLogs) {
    return sideEffect
        .postMCPSideEffect(ctx, List.of(changeLogs), fixture.context())
        .collect(Collectors.toList());
  }

  @Test
  public void testRollbackRestoreOfAMemberResendsItsVersionProperties() {
    // Runs A, B, C ingested v1, v2, v3. Rolling back B restores run A's v1 (isLatest=true).
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(ROLLBACK_SET, VersionSetFixture.classicSet(RB_V3))
            .stored(RB_V3, VersionSetFixture.version(ROLLBACK_SET, "c", true))
            .stored(
                RB_V1,
                VersionSetFixture.version(ROLLBACK_SET, "a", true),
                VersionSetFixture.runId("run-A"));
    final List<MCPItem> results =
        afterCommit(
            VersionSetFixture.rollbackContext(),
            fixture,
            VersionSetFixture.changeLog(
                RB_V1,
                VERSION_PROPERTIES_ASPECT_NAME,
                ChangeType.UPSERT,
                VersionSetFixture.version(ROLLBACK_SET, "a", true),
                VersionSetFixture.version(ROLLBACK_SET, "a", false),
                VersionSetFixture.runId("run-A")));

    assertEquals(results.size(), 1);
    final MCPItem resend = results.get(0);
    assertEquals(resend.getUrn(), RB_V1);
    assertEquals(resend.getAspectName(), VERSION_PROPERTIES_ASPECT_NAME);
    final VersionProperties resent = resend.getAspect(VersionProperties.class);
    assertEquals(resent.getVersionSet(), ROLLBACK_SET);
    assertEquals(resent.getSortId(), "a");
    assertFalse(resent.hasIsLatest(), "a proposal may not carry isLatest");
    assertEquals(resend.getSystemMetadata().getRunId(), "run-A");
    assertFalse(VersionSnapshotMarker.hasMarker(resend.getSystemMetadata()));
    assertTrue(
        results.stream()
            .noneMatch(i -> VERSION_SET_PROPERTIES_ASPECT_NAME.equals(i.getAspectName())),
        "the pointer stays on v3");
  }

  @Test
  public void testRollbackRestoreOfTheSetPointerResendsThePointersVersionProperties() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(ROLLBACK_SET, VersionSetFixture.classicSet(RB_V2))
            .stored(
                RB_V2,
                VersionSetFixture.version(ROLLBACK_SET, "b", false),
                VersionSetFixture.runId("run-B"));
    final List<MCPItem> results =
        afterCommit(
            VersionSetFixture.rollbackContext(),
            fixture,
            VersionSetFixture.changeLog(
                ROLLBACK_SET,
                VERSION_SET_PROPERTIES_ASPECT_NAME,
                ChangeType.UPSERT,
                VersionSetFixture.classicSet(RB_V2),
                VersionSetFixture.classicSet(RB_V3),
                VersionSetFixture.runId("run-B")));

    assertEquals(results.size(), 1);
    assertEquals(results.get(0).getUrn(), RB_V2);
    assertFalse(results.get(0).getAspect(VersionProperties.class).hasIsLatest());
    assertEquals(results.get(0).getSystemMetadata().getRunId(), "run-B");
  }

  @Test
  public void testWritesOutsideARollbackAreNotRepairedAfterCommit() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(ROLLBACK_SET, VersionSetFixture.classicSet(RB_V3))
            .stored(RB_V1, VersionSetFixture.version(ROLLBACK_SET, "a", true));
    assertTrue(
        afterCommit(
                TestOperationContexts.systemContextNoSearchAuthorization(),
                fixture,
                VersionSetFixture.changeLog(
                    RB_V1,
                    VERSION_PROPERTIES_ASPECT_NAME,
                    ChangeType.UPSERT,
                    VersionSetFixture.version(ROLLBACK_SET, "a", true),
                    null,
                    VersionSetFixture.runId("run-A")))
            .isEmpty());
  }

  @Test
  public void testRollbackDeleteOfAVersionIsLeftToTheDeleteRepair() {
    final VersionSetFixture fixture =
        new VersionSetFixture().stored(ROLLBACK_SET, VersionSetFixture.classicSet(RB_V2));
    assertTrue(
        afterCommit(
                VersionSetFixture.rollbackContext(),
                fixture,
                VersionSetFixture.changeLog(
                    RB_V2,
                    VERSION_PROPERTIES_ASPECT_NAME,
                    ChangeType.DELETE,
                    null,
                    VersionSetFixture.version(ROLLBACK_SET, "b", true),
                    VersionSetFixture.runId("run-B")))
            .isEmpty());
  }

  @Test
  public void testRollbackRestoreInAHeadSetIsNotResent() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(SNAPSHOT_SET_URN, storedSnapshotSet(SNAPSHOT_1_URN))
            .stored(SNAPSHOT_1_URN, snapshotProperties("1", "AAAAAAAA").setIsLatest(true));
    assertTrue(
        afterCommit(
                VersionSetFixture.rollbackContext(),
                fixture,
                VersionSetFixture.changeLog(
                    SNAPSHOT_1_URN,
                    VERSION_PROPERTIES_ASPECT_NAME,
                    ChangeType.UPSERT,
                    snapshotProperties("1", "AAAAAAAA").setIsLatest(true),
                    null,
                    markedFor(SNAPSHOT_1_URN)))
            .isEmpty(),
        "snapshots are read-only");
    // A member of a HEAD set that is not a snapshot (e.g. HEAD itself) is not re-sent either.
    assertTrue(
        afterCommit(
                VersionSetFixture.rollbackContext(),
                fixture,
                VersionSetFixture.changeLog(
                    SNAPSHOT_2_URN,
                    VERSION_PROPERTIES_ASPECT_NAME,
                    ChangeType.UPSERT,
                    snapshotProperties("2", "AAAAAAAB").setIsSnapshot(false),
                    null,
                    VersionSetFixture.runId("run-A")))
            .isEmpty());
  }

  @Test
  public void testRollbackResendOfAMemberAppliesOnlyToTheRowItWasReadFrom() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(ROLLBACK_SET, VersionSetFixture.classicSet(RB_V3))
            .stored(RB_V3, VersionSetFixture.version(ROLLBACK_SET, "c", true))
            .stored(
                RB_V1,
                VersionSetFixture.version(ROLLBACK_SET, "a", true),
                VersionSetFixture.runId("run-A").setVersion("3"));
    final List<MCPItem> results =
        afterCommit(
            VersionSetFixture.rollbackContext(),
            fixture,
            VersionSetFixture.changeLog(
                RB_V1,
                VERSION_PROPERTIES_ASPECT_NAME,
                ChangeType.UPSERT,
                VersionSetFixture.version(ROLLBACK_SET, "a", true),
                VersionSetFixture.version(ROLLBACK_SET, "a", false),
                VersionSetFixture.runId("run-other")));

    assertEquals(results.size(), 1);
    final MCPItem resend = results.get(0);
    assertEquals(resend.getSystemMetadata().getRunId(), "run-A", "the row's own run");
    assertEquals(resend.getHeader(HTTP_HEADER_IF_VERSION_MATCH).orElse(null), "3");
    assertTrue(resend.requiresExistingAspect(), "skipped when the row is gone");
  }

  @Test
  public void testRollbackRestoreOfARowAlreadyGoneIsNotResent() {
    final VersionSetFixture fixture =
        new VersionSetFixture().stored(ROLLBACK_SET, VersionSetFixture.classicSet(RB_V3));
    assertTrue(
        afterCommit(
                VersionSetFixture.rollbackContext(),
                fixture,
                VersionSetFixture.changeLog(
                    RB_V1,
                    VERSION_PROPERTIES_ASPECT_NAME,
                    ChangeType.UPSERT,
                    VersionSetFixture.version(ROLLBACK_SET, "a", true),
                    null,
                    VersionSetFixture.runId("run-A")))
            .isEmpty());
  }

  @Test
  public void testRollbackRestoreOfTheSetPointerResendIsConditionalOnThePointersRow() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(ROLLBACK_SET, VersionSetFixture.classicSet(RB_V2))
            .stored(
                RB_V2,
                VersionSetFixture.version(ROLLBACK_SET, "b", false),
                VersionSetFixture.runId("run-B").setVersion("7"));
    final List<MCPItem> results =
        afterCommit(
            VersionSetFixture.rollbackContext(),
            fixture,
            VersionSetFixture.changeLog(
                ROLLBACK_SET,
                VERSION_SET_PROPERTIES_ASPECT_NAME,
                ChangeType.UPSERT,
                VersionSetFixture.classicSet(RB_V2),
                VersionSetFixture.classicSet(RB_V3),
                VersionSetFixture.runId("run-B")));

    assertEquals(results.size(), 1);
    assertEquals(results.get(0).getHeader(HTTP_HEADER_IF_VERSION_MATCH).orElse(null), "7");
    assertTrue(results.get(0).requiresExistingAspect());
  }
}
