package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.versioning.SnapshotRule;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import io.datahubproject.metadata.context.ValidationContext;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class VersionSnapshotWriteValidatorTest {

  private static final Urn HEAD =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)");
  private static final Urn SNAPSHOT =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t~1,PROD)");
  private static final Urn COLUMN_COPY =
      UrnUtils.getUrn(
          "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db.t~1,PROD),col_a)");
  private static final Urn LIVE_COLUMN =
      UrnUtils.getUrn(
          "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD),col_a)");
  private static final String DATASET_KEY = "datasetKey";
  private static final String SCHEMA_FIELD_KEY = "schemaFieldKey";

  private AspectRetriever aspectRetriever;
  private RetrieverContext retrieverContext;
  private EntityRegistry registry;
  private VersionSnapshotWriteValidator validator;

  @BeforeMethod
  public void setup() {
    VersionSnapshotMarkers.clearCache();
    aspectRetriever = mock(AspectRetriever.class);
    retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);
    registry = mock(EntityRegistry.class);
    EntitySpec datasetSpec = entitySpec(DATASET_KEY, true);
    AspectSpec profileSpec = mock(AspectSpec.class);
    when(profileSpec.isTimeseries()).thenReturn(true);
    when(datasetSpec.getAspectSpec("datasetProfile")).thenReturn(profileSpec);
    when(registry.findEntitySpec("dataset")).thenReturn(Optional.of(datasetSpec));
    when(registry.getEntitySpec("dataset")).thenReturn(datasetSpec);
    EntitySpec fieldSpec = entitySpec(SCHEMA_FIELD_KEY, false);
    when(registry.findEntitySpec("schemaField")).thenReturn(Optional.of(fieldSpec));
    when(registry.getEntitySpec("schemaField")).thenReturn(fieldSpec);
    validator = validatorWith(rulesWith(Set.of("status")));
  }

  private static VersionSnapshotRules rulesWith(Set<String> writableAspects) {
    VersionSnapshotRules rules = mock(VersionSnapshotRules.class);
    when(rules.rule("dataset"))
        .thenReturn(
            Optional.of(new SnapshotRule("name", Set.of(), null, writableAspects, Set.of())));
    return rules;
  }

  private static VersionSnapshotWriteValidator validatorWith(VersionSnapshotRules rules) {
    return new VersionSnapshotWriteValidator(() -> rules)
        .setConfig(
            AspectPluginConfig.builder()
                .className(VersionSnapshotWriteValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of("UPSERT", "CREATE", "CREATE_ENTITY", "DELETE"))
                .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                .build());
  }

  @AfterMethod
  public void cleanup() {
    VersionSnapshotMarkers.clearCache();
  }

  private static EntitySpec entitySpec(String keyAspect, boolean versioned) {
    EntitySpec spec = mock(EntitySpec.class);
    when(spec.getKeyAspectName()).thenReturn(keyAspect);
    when(spec.hasAspect("versionProperties")).thenReturn(versioned);
    return spec;
  }

  private OperationContext context(boolean systemAuth, String exemptWriter) {
    OperationContext ctx = mock(OperationContext.class);
    when(ctx.isSystemAuth()).thenReturn(systemAuth);
    when(ctx.getEntityRegistry()).thenReturn(registry);
    when(ctx.withReadPreference(ReadPreference.PRIMARY)).thenReturn(ctx);
    when(ctx.getAspectRetriever()).thenReturn(aspectRetriever);
    when(ctx.getValidationContext())
        .thenReturn(ValidationContext.builder().snapshotWriterExemption(exemptWriter).build());
    return ctx;
  }

  /** Stores a marked key row for each urn, as a snapshot create would. */
  private void storeSnapshots(Urn... snapshots) {
    doAnswer(
            invocation -> {
              Map<Urn, Set<String>> request = invocation.getArgument(1);
              Map<Urn, Map<String, SystemAspect>> stored = new HashMap<>();
              for (Urn urn : snapshots) {
                if (request.containsKey(urn)) {
                  SystemAspect key = mock(SystemAspect.class);
                  when(key.getSystemMetadata())
                      .thenReturn(VersionSnapshotMarker.mark(new SystemMetadata(), urn));
                  stored.put(
                      urn,
                      Map.of(
                          "schemaField".equals(urn.getEntityType())
                              ? SCHEMA_FIELD_KEY
                              : DATASET_KEY,
                          key));
                }
              }
              return stored;
            })
        .when(aspectRetriever)
        .getLatestSystemAspects(any(), any());
  }

  private BatchItem item(Urn urn, String aspect, SystemMetadata systemMetadata) {
    BatchItem item = mock(BatchItem.class);
    when(item.getUrn()).thenReturn(urn);
    when(item.getAspectName()).thenReturn(aspect);
    when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(item.getSystemMetadata()).thenReturn(systemMetadata);
    EntitySpec spec = registry.getEntitySpec(urn.getEntityType());
    when(item.getEntitySpec()).thenReturn(spec);
    return item;
  }

  private BatchItem delete(Urn urn, String aspect) {
    BatchItem item = item(urn, aspect);
    when(item.getChangeType()).thenReturn(ChangeType.DELETE);
    return item;
  }

  private BatchItem item(Urn urn, String aspect) {
    return item(urn, aspect, new SystemMetadata());
  }

  private List<AspectValidationException> proposed(OperationContext ctx, BatchItem... items) {
    return validator
        .validateProposed(ctx, List.of(items), retrieverContext, null)
        .collect(Collectors.toList());
  }

  @Test
  public void testUserWriteToSnapshotColumnCopyAndOrphanColumnIsRejected() {
    storeSnapshots(SNAPSHOT, COLUMN_COPY);
    OperationContext user = context(false, null);

    assertEquals(proposed(user, item(SNAPSHOT, "globalTags")).size(), 1);
    assertEquals(proposed(user, item(COLUMN_COPY, "schemaFieldInfo")).size(), 1);
    // The column row does not exist yet, but its parent is a snapshot.
    VersionSnapshotMarkers.clearCache();
    storeSnapshots(SNAPSHOT);
    assertEquals(proposed(user, item(COLUMN_COPY, "schemaFieldInfo")).size(), 1);
  }

  @Test
  public void testSystemWriterMarkingANewColumnUnderASnapshotIsRejected() {
    storeSnapshots(SNAPSHOT);
    OperationContext system = context(true, null);

    // Refused twice: a plain system client may not set the marker, and the new column's parent is
    // a snapshot.
    SystemMetadata marked = VersionSnapshotMarker.mark(new SystemMetadata(), COLUMN_COPY);
    assertEquals(proposed(system, item(COLUMN_COPY, "schemaFieldInfo", marked)).size(), 2);

    SystemMetadata systemUpdate = VersionSnapshotMarker.mark(new SystemMetadata(), COLUMN_COPY);
    systemUpdate.getProperties().put(APP_SOURCE, SYSTEM_UPDATE_SOURCE);
    assertTrue(proposed(system, item(COLUMN_COPY, "schemaFieldInfo", systemUpdate)).isEmpty());
  }

  @Test
  public void testWritableStatusAndKeyAspectPassButTimeseriesIsRefused() {
    storeSnapshots(SNAPSHOT);
    OperationContext user = context(false, null);

    assertTrue(proposed(user, item(SNAPSHOT, "status")).isEmpty());
    assertTrue(proposed(user, item(SNAPSHOT, DATASET_KEY)).isEmpty());
    // Timeseries aspects are never writable, and the entity-service validates them like any item.
    assertEquals(proposed(user, item(SNAPSHOT, "datasetProfile")).size(), 1);
  }

  @Test
  public void testConfiguredWritableAspectsReplaceTheDefault() {
    storeSnapshots(SNAPSHOT);
    validator = validatorWith(rulesWith(Set.of("status", "domains", "datasetProfile")));
    OperationContext user = context(false, null);

    assertTrue(proposed(user, item(SNAPSHOT, "domains")).isEmpty());
    assertEquals(proposed(user, item(SNAPSHOT, "globalTags")).size(), 1);
    // A policy cannot make a timeseries aspect writable.
    assertEquals(proposed(user, item(SNAPSHOT, "datasetProfile")).size(), 1);
  }

  @Test
  public void testUncoveredTypeOrUnreadablePolicyLeavesOnlyStatusWritable() {
    storeSnapshots(SNAPSHOT);
    OperationContext user = context(false, null);

    VersionSnapshotRules uncovered = mock(VersionSnapshotRules.class);
    when(uncovered.rule("dataset")).thenReturn(Optional.empty());
    validator = validatorWith(uncovered);
    assertTrue(proposed(user, item(SNAPSHOT, "status")).isEmpty());
    assertEquals(proposed(user, item(SNAPSHOT, "domains")).size(), 1);

    VersionSnapshotRules broken = mock(VersionSnapshotRules.class);
    when(broken.rule("dataset"))
        .thenThrow(
            new VersionSnapshotException(
                VersionSnapshotException.Code.INVALID_SNAPSHOT_POLICY, "unknown aspect"));
    validator = validatorWith(broken);
    assertTrue(proposed(user, item(SNAPSHOT, "status")).isEmpty());
    assertEquals(proposed(user, item(SNAPSHOT, "domains")).size(), 1);
  }

  @Test
  public void testExemptWriterAndSystemUpdateRewriteMayWriteSnapshots() {
    storeSnapshots(SNAPSHOT);
    SystemMetadata marked = VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT);

    OperationContext exempt = context(true, "snapshotCreate");
    assertTrue(proposed(exempt, item(SNAPSHOT, "globalTags", marked)).isEmpty());

    SystemMetadata systemUpdate = new SystemMetadata();
    systemUpdate.setProperties(new StringMap(Map.of(APP_SOURCE, SYSTEM_UPDATE_SOURCE)));
    assertTrue(proposed(context(true, null), item(SNAPSHOT, "globalTags", systemUpdate)).isEmpty());
    // The system actor alone is not enough: a plain system write to a snapshot is refused.
    assertEquals(proposed(context(true, null), item(SNAPSHOT, "globalTags")).size(), 1);
  }

  @Test
  public void testMarkerOnlyFromExemptWriterOrSystemUpdateAndOnlyForOwnUrn() {
    SystemMetadata marked = VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT);
    SystemMetadata markedBySystemUpdate =
        VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT);
    markedBySystemUpdate.getProperties().put(APP_SOURCE, SYSTEM_UPDATE_SOURCE);

    // Forged marker from a user, even on a URN that is not yet a snapshot.
    assertEquals(proposed(context(false, null), item(SNAPSHOT, DATASET_KEY, marked)).size(), 1);
    // A plain system client (actions, the executor) may not set it either.
    assertEquals(proposed(context(true, null), item(SNAPSHOT, DATASET_KEY, marked)).size(), 1);
    assertTrue(
        proposed(context(true, null), item(SNAPSHOT, DATASET_KEY, markedBySystemUpdate)).isEmpty());
    assertTrue(
        proposed(context(false, "snapshotCreate"), item(SNAPSHOT, DATASET_KEY, marked)).isEmpty());
    // A write carrying a marker for another URN is not a snapshot write.
    assertEquals(proposed(context(true, "snapshotCreate"), item(HEAD, "status", marked)).size(), 1);
    // The HEAD pointer alone is server-only as well.
    SystemMetadata headOnly = new SystemMetadata();
    headOnly.setProperties(new StringMap(Map.of(VersionSnapshotMarker.HEAD_KEY, HEAD.toString())));
    assertEquals(proposed(context(false, null), item(HEAD, "globalTags", headOnly)).size(), 1);
  }

  @Test
  public void testUnmarkedDataIsUntouchedAndCostsNoRead() {
    OperationContext user = context(false, null);

    assertTrue(
        proposed(user, item(HEAD, "globalTags"), item(LIVE_COLUMN, "schemaFieldInfo")).isEmpty());
    verify(aspectRetriever, never()).getLatestSystemAspects(any(), any());
  }

  @Test
  public void testAspectDeleteOnSnapshotAllowsOnlyEntityDeleteAndWritableAspects() {
    storeSnapshots(SNAPSHOT, COLUMN_COPY);
    OperationContext user = context(false, null);

    assertTrue(proposed(user, delete(SNAPSHOT, DATASET_KEY)).isEmpty());
    assertTrue(proposed(user, delete(SNAPSHOT, "status")).isEmpty());
    assertEquals(proposed(user, delete(SNAPSHOT, "globalTags")).size(), 1);
    assertTrue(proposed(user, delete(COLUMN_COPY, SCHEMA_FIELD_KEY)).isEmpty());
    assertEquals(proposed(user, delete(COLUMN_COPY, "schemaFieldInfo")).size(), 1);
    assertTrue(proposed(context(true, "snapshotDelete"), delete(SNAPSHOT, "globalTags")).isEmpty());
  }

  @Test
  public void testColumnParentsAreLookedUpInOneRead() {
    storeSnapshots(SNAPSHOT);
    Urn other =
        UrnUtils.getUrn(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db.t~1,PROD),col_b)");

    assertEquals(
        proposed(
                context(false, null),
                item(COLUMN_COPY, "schemaFieldInfo"),
                item(other, "schemaFieldInfo"))
            .size(),
        2);
    // One read for the column rows, one for their parent.
    verify(aspectRetriever, times(2)).getLatestSystemAspects(any(), any());
  }

  @Test
  public void testFailedMarkerLookupFailsTheWrite() {
    doThrow(new IllegalStateException("storage down"))
        .when(aspectRetriever)
        .getLatestSystemAspects(any(), any());

    assertThrows(
        IllegalStateException.class,
        () -> proposed(context(false, null), item(SNAPSHOT, "globalTags")));
  }

  @Test
  public void testCallerVersionPropertiesWriteIsRejectedOnTheProposalButSideEffectsPassPreCommit() {
    storeSnapshots(SNAPSHOT);
    OperationContext user = context(false, null);
    SystemMetadata marked = VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT);

    assertEquals(proposed(user, item(SNAPSHOT, "versionProperties")).size(), 1);
    assertTrue(
        validator
            .validatePreCommit(
                user,
                List.of(changeMcp(item(SNAPSHOT, "versionProperties", marked))),
                retrieverContext,
                null)
            .findAny()
            .isEmpty());
  }

  private static ChangeMCP changeMcp(BatchItem base) {
    ChangeMCP change = mock(ChangeMCP.class);
    final Urn urn = base.getUrn();
    final String aspectName = base.getAspectName();
    final ChangeType changeType = base.getChangeType();
    final SystemMetadata systemMetadata = base.getSystemMetadata();
    final EntitySpec spec = base.getEntitySpec();
    when(change.getUrn()).thenReturn(urn);
    when(change.getAspectName()).thenReturn(aspectName);
    when(change.getChangeType()).thenReturn(changeType);
    when(change.getSystemMetadata()).thenReturn(systemMetadata);
    when(change.getEntitySpec()).thenReturn(spec);
    return change;
  }
}
