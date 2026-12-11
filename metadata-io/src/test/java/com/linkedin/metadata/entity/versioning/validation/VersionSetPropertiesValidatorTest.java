package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.testng.Assert;
import org.testng.annotations.Test;

/** The checks run on the merged value, so an UPSERT and a PATCH are checked the same way. */
public class VersionSetPropertiesValidatorTest {

  private static final Urn SET = UrnUtils.getUrn("urn:li:versionSet:(123456,dataset)");
  private static final Urn HEAD_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)");

  private static VersionSetProperties set() {
    return new VersionSetProperties()
        .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB);
  }

  private static ChangeMCP change(VersionSetProperties stored, VersionSetProperties proposed) {
    final ChangeMCP item = mock(ChangeMCP.class);
    when(item.getUrn()).thenReturn(SET);
    when(item.getAspectName()).thenReturn(VERSION_SET_PROPERTIES_ASPECT_NAME);
    when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(item.getAspect(VersionSetProperties.class)).thenReturn(proposed);
    when(item.getPreviousAspect(VersionSetProperties.class)).thenReturn(stored);
    return item;
  }

  private static Stream<AspectValidationException> validate(
      OperationFingerprint ctx, VersionSetProperties stored, VersionSetProperties proposed) {
    return VersionSetPropertiesValidator.validatePropertiesUpserts(
        ctx, List.of(change(stored, proposed)));
  }

  @Test
  public void testNewSetAndUnchangedSchemeAreAccepted() {
    Assert.assertTrue(validate(OperationFingerprint.EMPTY, null, set()).findAny().isEmpty());
    Assert.assertTrue(validate(OperationFingerprint.EMPTY, set(), set()).findAny().isEmpty());
  }

  @Test
  public void testSchemeCannotChange() {
    AspectValidationException exception =
        validate(
                OperationFingerprint.EMPTY,
                set(),
                new VersionSetProperties().setVersioningScheme(VersioningScheme.$UNKNOWN))
            .findAny()
            .get();
    Assert.assertTrue(exception.getMessage().contains("Versioning Scheme cannot change"));
  }

  @Test
  public void testClientCannotSetHeadOnExistingSet() {
    Assert.assertTrue(
        validate(OperationFingerprint.EMPTY, set(), set().setHead(HEAD_URN)).findAny().isPresent());
  }

  @Test
  public void testClientCannotDropServerFieldsOfSnapshotSet() {
    VersionSetProperties stored =
        set().setHead(HEAD_URN).setUrnKeyField("name").setLastServerLabel(3L);

    // A full UPSERT, or a PATCH that removes them, would wipe HEAD.
    Assert.assertTrue(validate(OperationFingerprint.EMPTY, stored, set()).findAny().isPresent());
  }

  @Test
  public void testEachServerFieldIsGuardedOnItsOwn() {
    VersionSetProperties stored =
        set().setHead(HEAD_URN).setUrnKeyField("name").setLastServerLabel(3L);
    OperationFingerprint exempt =
        VersionSnapshotWriters.markExempt(
            TestOperationContexts.systemContextNoSearchAuthorization(), "test-writer");

    for (VersionSetProperties proposed :
        List.of(
            set().setHead(HEAD_URN).setUrnKeyField("other").setLastServerLabel(3L),
            set().setHead(HEAD_URN).setUrnKeyField("name").setLastServerLabel(2L),
            set().setHead(HEAD_URN).setLastServerLabel(3L),
            set().setHead(HEAD_URN).setUrnKeyField("name"))) {
      Assert.assertTrue(
          validate(OperationFingerprint.EMPTY, stored, proposed).findAny().isPresent(),
          proposed.toString());
      Assert.assertTrue(
          validate(exempt, stored, proposed).findAny().isEmpty(), proposed.toString());
    }
  }

  @Test
  public void testClientMayResendStoredServerFields() {
    VersionSetProperties stored =
        set().setHead(HEAD_URN).setUrnKeyField("name").setLastServerLabel(3L);

    Assert.assertTrue(validate(OperationFingerprint.EMPTY, stored, stored).findAny().isEmpty());
  }

  @Test
  public void testSnapshotWriterMaySetServerFields() {
    OperationFingerprint exempt =
        VersionSnapshotWriters.markExempt(
            TestOperationContexts.systemContextNoSearchAuthorization(), "test-writer");

    Assert.assertTrue(
        validate(exempt, set(), set().setHead(HEAD_URN).setLastServerLabel(1L))
            .findAny()
            .isEmpty());
  }

  /** A restore replays the stored set, head included, onto a row that may not exist yet. */
  @Test
  public void testSystemUpdateRestoresServerFields() {
    VersionSetProperties restored =
        set().setHead(HEAD_URN).setUrnKeyField("name").setLastServerLabel(3L);
    ChangeMCP item = change(null, restored);
    SystemMetadata sm = new SystemMetadata();
    sm.setProperties(new StringMap(Map.of(APP_SOURCE, SYSTEM_UPDATE_SOURCE)));
    when(item.getSystemMetadata()).thenReturn(sm);
    OperationFingerprint system = mock(OperationFingerprint.class);
    when(system.isSystemAuth()).thenReturn(true);
    OperationFingerprint user = mock(OperationFingerprint.class);
    when(user.isSystemAuth()).thenReturn(false);

    Assert.assertTrue(
        VersionSetPropertiesValidator.validatePropertiesUpserts(system, List.of(item))
            .findAny()
            .isEmpty());
    Assert.assertTrue(
        VersionSetPropertiesValidator.validatePropertiesUpserts(user, List.of(item))
            .findAny()
            .isPresent());
  }

  /** A caller's proposal may not move latest of a set with a HEAD; the snapshot service may. */
  @Test
  public void testLatestOfASetWithAHeadIsRejectedOnTheProposal() {
    Urn setUrn = UrnUtils.getUrn("urn:li:versionSet:(snapshots,dataset)");
    Urn s2 = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,s2,PROD)");
    VersionSetProperties stored = set().setHead(HEAD_URN).setUrnKeyField("name").setLatest(s2);
    VersionSetProperties moved =
        set()
            .setHead(HEAD_URN)
            .setUrnKeyField("name")
            .setLatest(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,x,PROD)"));
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getLatestAspectObject(
            any(), eq(setUrn), eq(VERSION_SET_PROPERTIES_ASPECT_NAME)))
        .thenReturn(new Aspect(stored.data()));
    RetrieverContext retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);
    BatchItem proposal = mock(BatchItem.class);
    when(proposal.getUrn()).thenReturn(setUrn);
    when(proposal.getAspectName()).thenReturn(VERSION_SET_PROPERTIES_ASPECT_NAME);
    when(proposal.getAspect(VersionSetProperties.class)).thenReturn(moved);
    OperationFingerprint exempt =
        VersionSnapshotWriters.markExempt(
            TestOperationContexts.systemContextNoSearchAuthorization(), "test-writer");

    Assert.assertTrue(
        VersionSetPropertiesValidator.validateLatestProposals(
                OperationFingerprint.EMPTY, List.of(proposal), retrieverContext)
            .findAny()
            .isPresent());
    Assert.assertTrue(
        VersionSetPropertiesValidator.validateLatestProposals(
                exempt, List.of(proposal), retrieverContext)
            .findAny()
            .isEmpty());
    // Before commit the same change passes: there it comes from the versioning side effects.
    Assert.assertTrue(validate(OperationFingerprint.EMPTY, stored, moved).findAny().isEmpty());
  }

  @Test
  public void testAPatchThatMovesLatestOfASetWithAHeadIsRejected() {
    // A generic JSON patch carries no aspect on the proposal; the guard applies it to the stored
    // set.
    Urn setUrn = UrnUtils.getUrn("urn:li:versionSet:(snapshots,dataset)");
    VersionSetProperties stored =
        set()
            .setHead(HEAD_URN)
            .setUrnKeyField("name")
            .setLatest(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,s2,PROD)"));
    VersionSetProperties moved =
        set()
            .setHead(HEAD_URN)
            .setUrnKeyField("name")
            .setLatest(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,x,PROD)"));
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getLatestAspectObject(
            any(), eq(setUrn), eq(VERSION_SET_PROPERTIES_ASPECT_NAME)))
        .thenReturn(new Aspect(stored.data()));
    RetrieverContext retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);
    ChangeItemImpl patched = mock(ChangeItemImpl.class);
    when(patched.getAspect(VersionSetProperties.class)).thenReturn(moved);
    PatchItemImpl patch = mock(PatchItemImpl.class);
    when(patch.getUrn()).thenReturn(setUrn);
    when(patch.getAspectName()).thenReturn(VERSION_SET_PROPERTIES_ASPECT_NAME);
    when(patch.getChangeType()).thenReturn(ChangeType.PATCH);
    when(patch.applyPatch(any(), any())).thenReturn(patched);

    Assert.assertTrue(
        VersionSetPropertiesValidator.validateLatestProposals(
                OperationFingerprint.EMPTY, List.of(patch), retrieverContext)
            .findAny()
            .isPresent());
  }

  private static final Urn PLAIN_SET = UrnUtils.getUrn("urn:li:versionSet:(plain,dataset)");
  private static final Urn OTHER_SET = UrnUtils.getUrn("urn:li:versionSet:(other,dataset)");
  private static final Urn V1 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,v1,PROD)");
  private static final Urn V2 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,v2,PROD)");

  private static VersionProperties memberOf(Urn versionSet) {
    return new VersionProperties()
        .setVersionSet(versionSet)
        .setVersion(new VersionTag().setVersionTag("2"))
        .setSortId("AAAAAAAB");
  }

  private static BatchItem setProposal(Urn latest) {
    BatchItem item = mock(BatchItem.class);
    when(item.getUrn()).thenReturn(PLAIN_SET);
    when(item.getAspectName()).thenReturn(VERSION_SET_PROPERTIES_ASPECT_NAME);
    when(item.getAspect(VersionSetProperties.class)).thenReturn(set().setLatest(latest));
    return item;
  }

  private static BatchItem versionProposal(Urn urn, VersionProperties properties) {
    BatchItem item = mock(BatchItem.class);
    when(item.getUrn()).thenReturn(urn);
    when(item.getAspectName()).thenReturn(VERSION_PROPERTIES_ASPECT_NAME);
    when(item.getAspect(VersionProperties.class)).thenReturn(properties);
    return item;
  }

  /** The plain set's latest is V1; V2's stored versionProperties are given. */
  private static RetrieverContext plainSetWithStoredV2(VersionProperties storedV2) {
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getLatestAspectObject(
            any(), eq(PLAIN_SET), eq(VERSION_SET_PROPERTIES_ASPECT_NAME)))
        .thenReturn(new Aspect(set().setLatest(V1).data()));
    if (storedV2 != null) {
      when(aspectRetriever.getLatestAspectObject(any(), eq(V2), eq(VERSION_PROPERTIES_ASPECT_NAME)))
          .thenReturn(new Aspect(storedV2.data()));
    }
    RetrieverContext retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);
    return retrieverContext;
  }

  private static boolean rejected(
      OperationFingerprint ctx, RetrieverContext retrieverContext, BatchItem... items) {
    return VersionSetPropertiesValidator.validateLatestProposals(
            ctx, List.of(items), retrieverContext)
        .findAny()
        .isPresent();
  }

  @Test
  public void testLatestMustBeAMemberOfTheSet() {
    Assert.assertTrue(
        rejected(OperationFingerprint.EMPTY, plainSetWithStoredV2(null), setProposal(V2)));
    Assert.assertTrue(
        rejected(
            OperationFingerprint.EMPTY,
            plainSetWithStoredV2(memberOf(OTHER_SET)),
            setProposal(V2)));
    Assert.assertFalse(
        rejected(
            OperationFingerprint.EMPTY,
            plainSetWithStoredV2(memberOf(PLAIN_SET)),
            setProposal(V2)));
  }

  /** linkLatestVersion writes the new member and the set's latest in one batch. */
  @Test
  public void testAMemberLinkedInTheSameBatchCanBecomeLatest() {
    Assert.assertFalse(
        rejected(
            OperationFingerprint.EMPTY,
            plainSetWithStoredV2(null),
            versionProposal(V2, memberOf(PLAIN_SET)),
            setProposal(V2)));
    // The pending value wins over the stored one: moving V2 to another set in the same batch.
    Assert.assertTrue(
        rejected(
            OperationFingerprint.EMPTY,
            plainSetWithStoredV2(memberOf(PLAIN_SET)),
            versionProposal(V2, memberOf(OTHER_SET)),
            setProposal(V2)));
  }

  /** An unlink or a patch in the same batch counts, not the link still in storage. */
  @Test
  public void testAMemberUnlinkedOrPatchedAwayInTheSameBatchCannotBecomeLatest() {
    BatchItem unlink = versionProposal(V2, null);
    when(unlink.getChangeType()).thenReturn(ChangeType.DELETE);
    Assert.assertTrue(
        rejected(
            OperationFingerprint.EMPTY,
            plainSetWithStoredV2(memberOf(PLAIN_SET)),
            unlink,
            setProposal(V2)));

    ChangeItemImpl patched = mock(ChangeItemImpl.class);
    when(patched.getAspect(VersionProperties.class)).thenReturn(memberOf(OTHER_SET));
    PatchItemImpl moveAway = mock(PatchItemImpl.class);
    when(moveAway.getUrn()).thenReturn(V2);
    when(moveAway.getAspectName()).thenReturn(VERSION_PROPERTIES_ASPECT_NAME);
    when(moveAway.getChangeType()).thenReturn(ChangeType.PATCH);
    when(moveAway.applyPatch(any(), any())).thenReturn(patched);
    Assert.assertTrue(
        rejected(
            OperationFingerprint.EMPTY,
            plainSetWithStoredV2(memberOf(PLAIN_SET)),
            moveAway,
            setProposal(V2)));
  }

  @Test
  public void testExemptAndSystemUpdateWritesSkipTheMembershipCheck() {
    OperationFingerprint exempt =
        VersionSnapshotWriters.markExempt(
            TestOperationContexts.systemContextNoSearchAuthorization(), "test-writer");
    Assert.assertFalse(rejected(exempt, plainSetWithStoredV2(null), setProposal(V2)));

    BatchItem restore = setProposal(V2);
    SystemMetadata sm = new SystemMetadata();
    sm.setProperties(new StringMap(Map.of(APP_SOURCE, SYSTEM_UPDATE_SOURCE)));
    when(restore.getSystemMetadata()).thenReturn(sm);
    OperationFingerprint system = mock(OperationFingerprint.class);
    when(system.isSystemAuth()).thenReturn(true);
    Assert.assertFalse(rejected(system, plainSetWithStoredV2(null), restore));
  }

  @Test
  public void testUnchangedLatestIsNotChecked() {
    Assert.assertFalse(
        rejected(OperationFingerprint.EMPTY, plainSetWithStoredV2(null), setProposal(V1)));
  }

  private static BatchItem setPropertiesDelete(Urn versionSet) {
    BatchItem item = mock(BatchItem.class);
    when(item.getUrn()).thenReturn(versionSet);
    when(item.getAspectName()).thenReturn(VERSION_SET_PROPERTIES_ASPECT_NAME);
    when(item.getChangeType()).thenReturn(ChangeType.DELETE);
    return item;
  }

  /** SET has a HEAD; PLAIN_SET has none. */
  private static RetrieverContext storedSets() {
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getLatestAspectObject(
            any(), eq(SET), eq(VERSION_SET_PROPERTIES_ASPECT_NAME)))
        .thenReturn(new Aspect(set().setHead(HEAD_URN).setLatest(HEAD_URN).data()));
    when(aspectRetriever.getLatestAspectObject(
            any(), eq(PLAIN_SET), eq(VERSION_SET_PROPERTIES_ASPECT_NAME)))
        .thenReturn(new Aspect(set().setLatest(V1).data()));
    RetrieverContext retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);
    return retrieverContext;
  }

  private static boolean deleteRejected(OperationFingerprint ctx, BatchItem item) {
    return VersionSetPropertiesValidator.validateSetPropertiesDeletes(
            ctx, List.of(item), storedSets())
        .findAny()
        .isPresent();
  }

  @Test
  public void testSetPropertiesOfASetWithAHeadCanOnlyBeDeletedWithTheWholeSet() {
    Assert.assertTrue(deleteRejected(OperationFingerprint.EMPTY, setPropertiesDelete(SET)));
    Assert.assertFalse(deleteRejected(OperationFingerprint.EMPTY, setPropertiesDelete(PLAIN_SET)));
  }

  @Test
  public void testOnlyExemptAndSystemUpdateWritersMayDeleteSetPropertiesOfASetWithAHead()
      throws Exception {
    OperationContext system = TestOperationContexts.systemContextNoSearchAuthorization();
    Assert.assertFalse(
        deleteRejected(
            VersionSnapshotWriters.markExempt(system, "test-writer"), setPropertiesDelete(SET)));
    OperationContext rollback =
        system.toBuilder()
            .validationContext(
                system.getValidationContext().toBuilder().isRollbackDeletion(true).build())
            .build(system.getSessionActorContext(), false);
    // A rollback would leave a key-only set with orphaned snapshots.
    Assert.assertTrue(deleteRejected(rollback, setPropertiesDelete(SET)));

    BatchItem systemUpdate = setPropertiesDelete(SET);
    SystemMetadata sm = new SystemMetadata();
    sm.setProperties(new StringMap(Map.of(APP_SOURCE, SYSTEM_UPDATE_SOURCE)));
    when(systemUpdate.getSystemMetadata()).thenReturn(sm);
    Assert.assertFalse(deleteRejected(system, systemUpdate));
    // System credentials alone are not enough.
    Assert.assertTrue(deleteRejected(system, setPropertiesDelete(SET)));
  }
}
