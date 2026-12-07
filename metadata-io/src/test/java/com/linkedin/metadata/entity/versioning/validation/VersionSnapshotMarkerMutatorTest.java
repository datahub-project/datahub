package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.util.Pair;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class VersionSnapshotMarkerMutatorTest {

  private static final Urn SNAPSHOT =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t~1,PROD)");
  private static final Urn HEAD =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)");
  private static final String KEY_ASPECT = "datasetKey";

  private final VersionSnapshotMarkerMutator mutator =
      new VersionSnapshotMarkerMutator().setConfig(VersionSnapshotMarkerMutator.defaultConfig());
  private AspectRetriever aspectRetriever;
  private RetrieverContext retrieverContext;

  @BeforeMethod
  public void setup() {
    VersionSnapshotMarkers.clearCache();
    aspectRetriever = mock(AspectRetriever.class);
    final EntityRegistry registry = mock(EntityRegistry.class);
    final EntitySpec datasetSpec = mock(EntitySpec.class);
    when(datasetSpec.hasAspect("versionProperties")).thenReturn(true);
    when(datasetSpec.getKeyAspectName()).thenReturn(KEY_ASPECT);
    when(registry.findEntitySpec("dataset")).thenReturn(Optional.of(datasetSpec));
    when(registry.getEntitySpec("dataset")).thenReturn(datasetSpec);
    when(aspectRetriever.getEntityRegistry()).thenReturn(registry);
    retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);
  }

  private void storeSnapshotKeyRow() {
    final SystemMetadata keyMetadata = VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT);
    keyMetadata.getProperties().put(VersionSnapshotMarker.HEAD_KEY, HEAD.toString());
    final SystemAspect key = mock(SystemAspect.class);
    when(key.getSystemMetadata()).thenReturn(keyMetadata);
    when(aspectRetriever.getLatestSystemAspects(any(OperationFingerprint.class), any()))
        .thenReturn(Map.of(SNAPSHOT, Map.of(KEY_ASPECT, key)));
  }

  private static ChangeMCP itemWith(SystemMetadata systemMetadata) {
    final ChangeMCP item = mock(ChangeMCP.class);
    when(item.getUrn()).thenReturn(SNAPSHOT);
    when(item.getSystemMetadata()).thenReturn(systemMetadata);
    return item;
  }

  /** A context the snapshot engine marked exempt, as it passes to the entity service. */
  private static OperationFingerprint exemptWriter() {
    return VersionSnapshotWriters.markExempt(
        TestOperationContexts.systemContextNoSearchAuthorization(), "test");
  }

  private static OperationFingerprint writer(boolean systemAuth) {
    final OperationFingerprint ctx = mock(OperationFingerprint.class);
    when(ctx.isSystemAuth()).thenReturn(systemAuth);
    return ctx;
  }

  private List<Pair<ChangeMCP, Boolean>> mutate(OperationFingerprint ctx, ChangeMCP item) {
    return mutator.writeMutation(ctx, List.of(item), retrieverContext).collect(Collectors.toList());
  }

  @Test
  public void testExemptWriterGetsMarkerAndHeadFromKeyRow() {
    storeSnapshotKeyRow();
    final ChangeMCP item = itemWith(new SystemMetadata());

    final List<Pair<ChangeMCP, Boolean>> result = mutate(exemptWriter(), item);

    assertTrue(result.get(0).getSecond());
    assertTrue(VersionSnapshotMarker.isSnapshotWrite(SNAPSHOT, item.getSystemMetadata()));
    assertEquals(VersionSnapshotMarker.headOf(item.getSystemMetadata()), HEAD);
  }

  @Test
  public void testSystemUpdateWriteGetsMarker() {
    storeSnapshotKeyRow();
    final SystemMetadata systemUpdate = new SystemMetadata();
    systemUpdate.setProperties(new StringMap(Map.of(APP_SOURCE, SYSTEM_UPDATE_SOURCE)));
    final ChangeMCP item = itemWith(systemUpdate);

    mutate(writer(true), item);

    assertTrue(VersionSnapshotMarker.isSnapshotWrite(SNAPSHOT, item.getSystemMetadata()));
  }

  @Test
  public void testOrdinaryWriterOfAWritableAspectGetsTheMarker() {
    storeSnapshotKeyRow();
    final ChangeMCP item = itemWith(new SystemMetadata());

    final List<Pair<ChangeMCP, Boolean>> result = mutate(writer(false), item);

    assertTrue(result.get(0).getSecond());
    assertTrue(VersionSnapshotMarker.isSnapshotWrite(SNAPSHOT, item.getSystemMetadata()));
  }

  @Test
  public void testUrnsThatCannotBeSnapshotsCostNoRead() {
    final ChangeMCP item = mock(ChangeMCP.class);
    when(item.getUrn()).thenReturn(HEAD);
    when(item.getSystemMetadata()).thenReturn(new SystemMetadata());

    final List<Pair<ChangeMCP, Boolean>> result = mutate(writer(false), item);

    assertFalse(result.get(0).getSecond());
    verify(aspectRetriever, never()).getLatestSystemAspects(any(OperationFingerprint.class), any());
  }

  @Test
  public void testNoMarkerWhenTheKeyRowIsNotASnapshot() {
    when(aspectRetriever.getLatestSystemAspects(any(OperationFingerprint.class), any()))
        .thenReturn(Map.of());
    final ChangeMCP item = itemWith(new SystemMetadata());

    final List<Pair<ChangeMCP, Boolean>> result = mutate(exemptWriter(), item);

    assertFalse(result.get(0).getSecond());
    assertFalse(VersionSnapshotMarker.hasMarker(item.getSystemMetadata()));
  }
}
