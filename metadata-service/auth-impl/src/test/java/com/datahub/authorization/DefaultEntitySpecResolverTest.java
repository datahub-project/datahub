package com.datahub.authorization;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.datahub.authentication.group.GroupService;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.versionset.VersionSetProperties;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.OperationContextConfig;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DefaultEntitySpecResolverTest {

  private static final Urn HEAD =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)");
  private static final Urn SNAPSHOT =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t~1,PROD)");
  private static final Urn HEAD_COLUMN = UrnUtils.getUrn("urn:li:schemaField:(" + HEAD + ",col_a)");
  private static final Urn SNAPSHOT_COLUMN =
      UrnUtils.getUrn("urn:li:schemaField:(" + SNAPSHOT + ",col_a)");
  private static final Urn VERSION_SET = UrnUtils.getUrn("urn:li:versionSet:(abc,dataset)");
  private static final String HEAD_OWNER = "urn:li:corpuser:head_owner";
  private static final String SNAPSHOT_OWNER = "urn:li:corpuser:snapshot_owner";
  private static final String SET_OWNER = "urn:li:corpuser:set_owner";

  private OperationContext opContext;
  private AspectRetriever aspectRetriever;
  private SystemEntityClient entityClient;
  private DefaultEntitySpecResolver resolver;

  @BeforeMethod
  public void setup() throws Exception {
    VersionSnapshotMarkers.clearCache();
    opContext = mock(OperationContext.class);
    aspectRetriever = mock(AspectRetriever.class);
    final EntityRegistry registry = mock(EntityRegistry.class);
    final EntitySpec datasetSpec = mock(EntitySpec.class);
    when(datasetSpec.hasAspect("versionProperties")).thenReturn(true);
    when(datasetSpec.getKeyAspectName()).thenReturn("datasetKey");
    when(registry.findEntitySpec("dataset")).thenReturn(Optional.of(datasetSpec));
    when(registry.getEntitySpec("dataset")).thenReturn(datasetSpec);
    when(opContext.getEntityRegistry()).thenReturn(registry);
    when(opContext.withReadPreference(ReadPreference.PRIMARY)).thenReturn(opContext);
    when(opContext.getAspectRetriever()).thenReturn(aspectRetriever);
    setEntitySnapshotting(true);

    entityClient = mock(SystemEntityClient.class);
    stubOwner(HEAD, HEAD_OWNER);
    stubOwner(SNAPSHOT, SNAPSHOT_OWNER);
    resolver = new DefaultEntitySpecResolver(opContext, entityClient, mock(GroupService.class));
  }

  private void setEntitySnapshotting(boolean enabled) {
    when(opContext.getOperationContextConfig())
        .thenReturn(OperationContextConfig.builder().entitySnapshotting(enabled).build());
  }

  @AfterMethod
  public void cleanup() {
    VersionSnapshotMarkers.clearCache();
  }

  private void stubOwner(Urn urn, String owner) throws Exception {
    final Ownership ownership =
        new Ownership()
            .setOwners(
                new OwnerArray(
                    new Owner().setOwner(UrnUtils.getUrn(owner)).setType(OwnershipType.NONE)));
    final EntityResponse response =
        new EntityResponse()
            .setAspects(
                new EnvelopedAspectMap(
                    Map.of(
                        Constants.OWNERSHIP_ASPECT_NAME,
                        new EnvelopedAspect().setValue(new Aspect(ownership.data())))));
    when(entityClient.getV2(
            any(), eq(urn.getEntityType()), eq(urn), eq(Set.of(Constants.OWNERSHIP_ASPECT_NAME))))
        .thenReturn(response);
  }

  private ResolvedEntitySpec resolve(Urn urn) {
    return resolver.resolve(
        new com.datahub.authorization.EntitySpec(urn.getEntityType(), urn.toString()), opContext);
  }

  @Test
  public void testSnapshotResolvesOwnersAgainstHeadAndMatchesUrnOnBoth() {
    VersionSnapshotMarkers.remember(SNAPSHOT, HEAD);

    final ResolvedEntitySpec resolved = resolve(SNAPSHOT);

    assertEquals(resolved.getOwners(), Set.of(HEAD_OWNER));
    assertEquals(
        resolved.getFieldValues(EntityFieldType.URN), Set.of(SNAPSHOT.toString(), HEAD.toString()));
    assertEquals(
        resolved.getFieldValues(EntityFieldType.RESOURCE_URN),
        Set.of(SNAPSHOT.toString(), HEAD.toString()));
    assertEquals(resolved.getFieldValues(EntityFieldType.TYPE), Set.of("dataset"));
  }

  @Test
  public void testColumnCopyResolvesAgainstHeadColumn() throws Exception {
    VersionSnapshotMarkers.remember(SNAPSHOT_COLUMN, HEAD_COLUMN);
    stubOwner(HEAD_COLUMN, HEAD_OWNER);

    final ResolvedEntitySpec resolved = resolve(SNAPSHOT_COLUMN);

    assertEquals(resolved.getOwners(), Set.of(HEAD_OWNER));
    assertEquals(
        resolved.getFieldValues(EntityFieldType.URN),
        Set.of(SNAPSHOT_COLUMN.toString(), HEAD_COLUMN.toString()));
  }

  private void stubVersionSetHead(boolean headExists) throws Exception {
    final VersionSetProperties props = new VersionSetProperties().setHead(HEAD).setLatest(SNAPSHOT);
    final EntityResponse response =
        new EntityResponse()
            .setAspects(
                new EnvelopedAspectMap(
                    Map.of(
                        Constants.VERSION_SET_PROPERTIES_ASPECT_NAME,
                        new EnvelopedAspect().setValue(new Aspect(props.data())))));
    when(entityClient.getV2(
            any(),
            eq("versionSet"),
            eq(VERSION_SET),
            eq(Set.of(Constants.VERSION_SET_PROPERTIES_ASPECT_NAME))))
        .thenReturn(response);
    when(entityClient.exists(any(), eq(HEAD), eq(true))).thenReturn(headExists);
  }

  @Test
  public void testVersionSetResolvesAgainstHead() throws Exception {
    stubVersionSetHead(true);

    final ResolvedEntitySpec resolved = resolve(VERSION_SET);

    verify(opContext).withReadPreference(ReadPreference.PRIMARY);
    assertEquals(resolved.getOwners(), Set.of(HEAD_OWNER));
    assertEquals(
        resolved.getFieldValues(EntityFieldType.URN),
        Set.of(VERSION_SET.toString(), HEAD.toString()));
    // A type=versionSet policy still matches a set authorized through its HEAD.
    assertEquals(resolved.getFieldValues(EntityFieldType.TYPE), Set.of("versionSet", "dataset"));
  }

  @Test
  public void testVersionSetWithDeletedHeadResolvesAsItself() throws Exception {
    stubVersionSetHead(false);
    stubOwner(VERSION_SET, SET_OWNER);

    final ResolvedEntitySpec resolved = resolve(VERSION_SET);

    assertEquals(resolved.getOwners(), Set.of(SET_OWNER));
    assertEquals(resolved.getFieldValues(EntityFieldType.URN), Set.of(VERSION_SET.toString()));
  }

  @Test
  public void testMarkedSnapshotWithoutHeadIsDenied() {
    VersionSnapshotMarkers.remember(SNAPSHOT, null);

    final ResolvedEntitySpec resolved = resolve(SNAPSHOT);

    assertTrue(resolved.getOwners().isEmpty());
    assertTrue(resolved.getFieldValues(EntityFieldType.URN).isEmpty());
  }

  @Test
  public void testSnapshotLookupFailureIsDenied() {
    when(aspectRetriever.getLatestSystemAspects(any(), any()))
        .thenThrow(new RuntimeException("storage unavailable"));

    final ResolvedEntitySpec resolved = resolve(SNAPSHOT);

    assertTrue(resolved.getOwners().isEmpty());
    assertTrue(resolved.getFieldValues(EntityFieldType.URN).isEmpty());
  }

  @Test
  public void testVersionSetLookupFailureIsDenied() throws Exception {
    when(entityClient.getV2(
            any(),
            eq("versionSet"),
            eq(VERSION_SET),
            eq(Set.of(Constants.VERSION_SET_PROPERTIES_ASPECT_NAME))))
        .thenThrow(new RuntimeException("storage unavailable"));

    final ResolvedEntitySpec resolved = resolve(VERSION_SET);

    assertTrue(resolved.getOwners().isEmpty());
    assertTrue(resolved.getFieldValues(EntityFieldType.URN).isEmpty());
  }

  @Test
  public void testHeadPointingAtAnotherSnapshotIsNotChased() throws Exception {
    final Urn otherSnapshot =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t~2,PROD)");
    stubOwner(otherSnapshot, "urn:li:corpuser:other_snapshot_owner");
    VersionSnapshotMarkers.remember(otherSnapshot, HEAD);
    VersionSnapshotMarkers.remember(SNAPSHOT, otherSnapshot);

    final ResolvedEntitySpec resolved = resolve(SNAPSHOT);

    assertEquals(resolved.getOwners(), Set.of("urn:li:corpuser:other_snapshot_owner"));
    assertEquals(
        resolved.getFieldValues(EntityFieldType.URN),
        Set.of(SNAPSHOT.toString(), otherSnapshot.toString()));
  }

  @Test
  public void testSnapshotWhoseHeadIsItselfResolvesWithoutError() {
    VersionSnapshotMarkers.remember(SNAPSHOT, SNAPSHOT);

    final ResolvedEntitySpec resolved = resolve(SNAPSHOT);

    assertEquals(resolved.getOwners(), Set.of(SNAPSHOT_OWNER));
    assertEquals(resolved.getFieldValues(EntityFieldType.URN), Set.of(SNAPSHOT.toString()));
  }

  @Test
  public void testUnmarkedEntityIsUnchangedAndCausesNoMarkerLookup() {
    final ResolvedEntitySpec resolved = resolve(HEAD);

    assertEquals(resolved.getOwners(), Set.of(HEAD_OWNER));
    assertEquals(resolved.getFieldValues(EntityFieldType.URN), Set.of(HEAD.toString()));
    verify(aspectRetriever, never()).getLatestSystemAspects(any(), any());
    verify(opContext, never()).withReadPreference(any());
  }

  @Test
  public void testSnapshotAndVersionSetResolveAsThemselvesWhenSnapshottingIsOff() throws Exception {
    setEntitySnapshotting(false);
    VersionSnapshotMarkers.remember(SNAPSHOT, HEAD);
    stubVersionSetHead(true);

    final ResolvedEntitySpec snapshot = resolve(SNAPSHOT);
    final ResolvedEntitySpec versionSet = resolve(VERSION_SET);

    assertEquals(snapshot.getClass(), ResolvedEntitySpec.class);
    assertEquals(snapshot.getOwners(), Set.of(SNAPSHOT_OWNER));
    assertEquals(snapshot.getFieldValues(EntityFieldType.URN), Set.of(SNAPSHOT.toString()));
    assertEquals(versionSet.getFieldValues(EntityFieldType.URN), Set.of(VERSION_SET.toString()));
    verify(entityClient, never())
        .getV2(
            any(),
            eq(Constants.VERSION_SET_ENTITY_NAME),
            eq(VERSION_SET),
            eq(Set.of(Constants.VERSION_SET_PROPERTIES_ASPECT_NAME)));
  }
}
