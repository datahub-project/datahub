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
import com.linkedin.common.Status;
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
import com.linkedin.metadata.entity.versioning.sideeffects.VersionSetFixture;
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

  /**
   * The plain set's latest is V1, which no longer exists (so the latest rule, not a visible stored
   * latest, decides); V2's stored versionProperties are given, and V2 is indexed in the set.
   */
  private static RetrieverContext plainSetWithStoredV2(VersionProperties storedV2) {
    VersionSetFixture fixture =
        new VersionSetFixture().stored(PLAIN_SET, set().setLatest(V1)).indexed(PLAIN_SET, V2);
    if (storedV2 != null) {
      fixture.stored(V2, storedV2);
    }
    return fixture.context();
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

  // ---------------------------------------------------------------------------
  // Classic sets (no HEAD): latest is the newest visible version, never a pin
  // ---------------------------------------------------------------------------

  private static final Urn CLASSIC = VersionSetFixture.versionSet("classic");
  private static final Urn C1 = VersionSetFixture.dataset("c1");
  private static final Urn C2 = VersionSetFixture.dataset("c2");
  private static final Urn C3 = VersionSetFixture.dataset("c3");

  private static BatchItem classicSetWrite(Urn latest) {
    BatchItem item = mock(BatchItem.class);
    when(item.getUrn()).thenReturn(CLASSIC);
    when(item.getAspectName()).thenReturn(VERSION_SET_PROPERTIES_ASPECT_NAME);
    when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(item.getAspect(VersionSetProperties.class))
        .thenReturn(VersionSetFixture.classicSet(latest));
    return item;
  }

  /** CLASSIC stores {@code latest} as its pointer; every member given is indexed, highest first. */
  private static VersionSetFixture classic(Urn latest, Urn... indexedHighestFirst) {
    return new VersionSetFixture()
        .stored(CLASSIC, VersionSetFixture.classicSet(latest))
        .indexed(CLASSIC, indexedHighestFirst);
  }

  private static List<AspectValidationException> problems(
      VersionSetFixture fixture, BatchItem... items) {
    return VersionSetPropertiesValidator.validateLatestProposals(
            OperationFingerprint.EMPTY, List.of(items), fixture.context())
        .toList();
  }

  /**
   * v1 and v2 visible, v2 latest: writing latest=v1 would pin an older version and hide v2 from
   * default search. Refused from the stored pointer alone, without a search.
   */
  @Test
  public void testClassicSetRefusesLatestBelowAVisibleLatest() {
    VersionSetFixture fixture =
        classic(C2, C2, C1)
            .stored(C1, VersionSetFixture.version(CLASSIC, "1", false))
            .stored(C2, VersionSetFixture.version(CLASSIC, "2", true));

    List<AspectValidationException> problems = problems(fixture, classicSetWrite(C1));

    Assert.assertEquals(problems.size(), 1);
    Assert.assertTrue(
        problems.get(0).getMsg().contains("latest is decided by DataHub"),
        problems.get(0).getMsg());
    Assert.assertEquals(fixture.scrolls(), 0);
  }

  /** v2 soft-deleted: v1 is the newest visible version, so naming it is accepted. */
  @Test
  public void testClassicSetAcceptsTheRulesPickOffASoftDeletedLatest() {
    VersionSetFixture fixture =
        classic(C2, C2, C1)
            .stored(C1, VersionSetFixture.version(CLASSIC, "1", false))
            .stored(
                C2, VersionSetFixture.version(CLASSIC, "2", true), new Status().setRemoved(true));

    Assert.assertTrue(problems(fixture, classicSetWrite(C1)).isEmpty());
  }

  /** v2 in a stage hidden from search: v1 is the newest visible version. */
  @Test
  public void testClassicSetAcceptsTheRulesPickOffALatestInAHiddenStage() {
    VersionSetFixture fixture =
        classic(C2, C2, C1)
            .stored(C1, VersionSetFixture.version(CLASSIC, "1", false))
            .stored(C2, VersionSetFixture.version(CLASSIC, "2", true), VersionSetFixture.hidden());

    Assert.assertTrue(problems(fixture, classicSetWrite(C1)).isEmpty());
  }

  /** v3 latest but hidden, v2 and v1 visible: only v2 (the newest visible) may replace it. */
  @Test
  public void testClassicSetOffAHiddenLatestTakesOnlyTheNewestVisible() {
    VersionSetFixture fixture =
        classic(C3, C3, C2, C1)
            .stored(C1, VersionSetFixture.version(CLASSIC, "1", false))
            .stored(C2, VersionSetFixture.version(CLASSIC, "2", false))
            .stored(
                C3, VersionSetFixture.version(CLASSIC, "3", true), new Status().setRemoved(true));

    Assert.assertEquals(problems(fixture, classicSetWrite(C1)).size(), 1);
    Assert.assertTrue(problems(fixture, classicSetWrite(C2)).isEmpty());
  }

  /** The stored latest was hard-deleted (no versionProperties left): only the rule's pick. */
  @Test
  public void testClassicSetOffAHardDeletedLatestTakesOnlyTheRulesPick() {
    VersionSetFixture fixture =
        classic(C3, C3, C2, C1)
            .stored(C1, VersionSetFixture.version(CLASSIC, "1", false))
            .stored(C2, VersionSetFixture.version(CLASSIC, "2", false));

    Assert.assertTrue(problems(fixture, classicSetWrite(C2)).isEmpty());
    Assert.assertEquals(problems(fixture, classicSetWrite(C1)).size(), 1);
  }

  /**
   * An inconsistent stored state (latest v1 while v2 is newer and visible) may be repaired upward
   * to the rule's pick; a newer visible member that is not the newest still is not accepted.
   */
  @Test
  public void testClassicSetMayMoveUpToTheRulesPick() {
    VersionSetFixture twoVisible =
        classic(C1, C2, C1)
            .stored(C1, VersionSetFixture.version(CLASSIC, "1", true))
            .stored(C2, VersionSetFixture.version(CLASSIC, "2", false));
    Assert.assertTrue(problems(twoVisible, classicSetWrite(C2)).isEmpty());

    VersionSetFixture threeVisible =
        classic(C1, C3, C2, C1)
            .stored(C1, VersionSetFixture.version(CLASSIC, "1", true))
            .stored(C2, VersionSetFixture.version(CLASSIC, "2", false))
            .stored(C3, VersionSetFixture.version(CLASSIC, "3", false));
    Assert.assertEquals(problems(threeVisible, classicSetWrite(C2)).size(), 1);
    Assert.assertTrue(problems(threeVisible, classicSetWrite(C3)).isEmpty());
  }

  /** A version linked in the same batch, above the visible latest, may be named latest. */
  @Test
  public void testClassicSetAcceptsANewerVersionLinkedInTheSameBatch() {
    VersionSetFixture fixture =
        classic(C2, C2, C1)
            .stored(C1, VersionSetFixture.version(CLASSIC, "1", false))
            .stored(C2, VersionSetFixture.version(CLASSIC, "2", true));

    Assert.assertTrue(
        problems(
                fixture,
                versionProposal(C3, VersionSetFixture.version(CLASSIC, "3")),
                classicSetWrite(C3))
            .isEmpty());
    // Linked in the same batch but below the visible latest: still a pin.
    Assert.assertEquals(
        problems(
                fixture,
                versionProposal(C3, VersionSetFixture.version(CLASSIC, "0")),
                classicSetWrite(C3))
            .size(),
        1);
  }

  /** A non-member is refused with the membership message, before any rule check. */
  @Test
  public void testClassicSetStillRefusesANonMember() {
    VersionSetFixture fixture =
        classic(C2, C2, C1)
            .stored(C1, VersionSetFixture.version(CLASSIC, "1", false))
            .stored(C2, VersionSetFixture.version(CLASSIC, "2", true));

    List<AspectValidationException> problems = problems(fixture, classicSetWrite(C3));
    Assert.assertEquals(problems.size(), 1);
    Assert.assertTrue(problems.get(0).getMsg().contains("is not linked to it"));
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

  // ---------------------------------------------------------------------------
  // HEAD sets: a non-exempt writer may move latest only off a stored latest that no longer exists
  // or is hidden, and only to what the latest rule picks (the background repair after a delete or
  // a restore).
  // ---------------------------------------------------------------------------

  private static final Urn ORDERS = VersionSetFixture.versionSet("orders");
  private static final Urn ORDERS_HEAD = VersionSetFixture.dataset("orders");
  private static final Urn S1 = VersionSetFixture.dataset("orders-s1");
  private static final Urn S2 = VersionSetFixture.dataset("orders-s2");
  private static final Urn S0 = VersionSetFixture.dataset("orders-s0");

  private static VersionProperties snapshotVp(String label, String sortId, boolean latest) {
    return VersionSetFixture.snapshot(ORDERS, label, sortId).setIsLatest(latest);
  }

  private static VersionSetFixture orders(Urn latest) {
    return new VersionSetFixture()
        .stored(ORDERS, VersionSetFixture.headSet(ORDERS_HEAD, latest))
        .stored(ORDERS_HEAD, VersionSetFixture.head(ORDERS))
        .indexed(ORDERS, ORDERS_HEAD, S2, S1);
  }

  private static BatchItem ordersProposal(Urn storedLatest, Urn latest) {
    BatchItem item = mock(BatchItem.class);
    when(item.getUrn()).thenReturn(ORDERS);
    when(item.getAspectName()).thenReturn(VERSION_SET_PROPERTIES_ASPECT_NAME);
    when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(item.getAspect(VersionSetProperties.class))
        .thenReturn(VersionSetFixture.headSet(ORDERS_HEAD, storedLatest).setLatest(latest));
    return item;
  }

  private static boolean ordersRejected(VersionSetFixture fixture, BatchItem proposal) {
    return VersionSetPropertiesValidator.validateLatestProposals(
            OperationFingerprint.EMPTY, List.of(proposal), fixture.context())
        .findAny()
        .isPresent();
  }

  @Test
  public void testHeadSet_latestMovedOffVisibleLatest_refused() {
    VersionSetFixture fixture =
        orders(S2).stored(S2, snapshotVp("2", "C", true)).stored(S1, snapshotVp("1", "B", false));
    Assert.assertTrue(ordersRejected(fixture, ordersProposal(S2, S1)));
    Assert.assertEquals(fixture.scrolls(), 0, "a stored latest that exists is refused unsearched");
  }

  @Test
  public void testHeadSet_latestToHeadWhileSnapshotVisible_refused() {
    VersionSetFixture fixture =
        orders(S2)
            .stored(S2, snapshotVp("2", "C", true), new Status().setRemoved(true))
            .stored(S1, snapshotVp("1", "B", false));
    Assert.assertTrue(ordersRejected(fixture, ordersProposal(S2, ORDERS_HEAD)));
  }

  @Test
  public void testHeadSet_ruleLatestIsAcceptedWhenStoredLatestIsGone() {
    // S2 was hard-deleted; the repair proposes S1, which the rule picks.
    VersionSetFixture fixture = orders(S2).stored(S1, snapshotVp("1", "B", false));
    Assert.assertFalse(ordersRejected(fixture, ordersProposal(S2, S1)));
  }

  @Test
  public void testHeadSet_otherLatestIsRefusedWhenStoredLatestIsGone() {
    // Only the rule's pick gets through: not HEAD while S1 is visible.
    VersionSetFixture fixture = orders(S2).stored(S1, snapshotVp("1", "B", false));
    Assert.assertTrue(ordersRejected(fixture, ordersProposal(S2, ORDERS_HEAD)));
  }

  @Test
  public void testHeadSet_ruleLatestIsAcceptedWhenStoredLatestIsSoftDeleted() {
    // A restore by status delete, or a repair after a hard delete, moves latest off a
    // soft-deleted pointer to the rule's pick.
    VersionSetFixture fixture =
        orders(S2)
            .stored(S2, snapshotVp("2", "C", true), new Status().setRemoved(true))
            .stored(S1, snapshotVp("1", "B", false));
    Assert.assertFalse(ordersRejected(fixture, ordersProposal(S2, S1)));
  }

  @Test
  public void testHeadSet_ruleLatestIsAcceptedWhenStoredLatestIsInAHiddenStage() {
    VersionSetFixture fixture =
        orders(S2)
            .stored(S2, snapshotVp("2", "C", true), VersionSetFixture.hidden())
            .stored(S1, snapshotVp("1", "B", false));
    Assert.assertFalse(ordersRejected(fixture, ordersProposal(S2, S1)));
  }

  @Test
  public void testHeadSet_restoredLatestIsAcceptedWhileTheIndexStillShowsItRemoved() {
    // S2's status was just deleted (a restore), and the index hasn't caught up: it still shows S2
    // removed. The guard reads the proposed S2 from storage, where it is visible.
    VersionSetFixture fixture =
        orders(S1)
            .stored(S2, snapshotVp("2", "C", false))
            .stored(S1, snapshotVp("1", "B", true), new Status().setRemoved(true))
            .indexedAsHidden(S2);
    Assert.assertFalse(ordersRejected(fixture, ordersProposal(S1, S2)));
  }

  @Test
  public void testHeadSet_otherLatestIsRefusedWhenStoredLatestIsHidden() {
    // S1 is the rule's pick; an older visible snapshot is not.
    VersionSetFixture fixture =
        orders(S2)
            .indexed(ORDERS, ORDERS_HEAD, S2, S1, S0)
            .stored(S2, snapshotVp("2", "C", true), new Status().setRemoved(true))
            .stored(S1, snapshotVp("1", "B", false))
            .stored(S0, snapshotVp("0", "A", false));
    Assert.assertTrue(ordersRejected(fixture, ordersProposal(S2, S0)));
    VersionSetFixture staged =
        orders(S2)
            .indexed(ORDERS, ORDERS_HEAD, S2, S1, S0)
            .stored(S2, snapshotVp("2", "C", true), VersionSetFixture.hidden())
            .stored(S1, snapshotVp("1", "B", false))
            .stored(S0, snapshotVp("0", "A", false));
    Assert.assertTrue(ordersRejected(staged, ordersProposal(S2, S0)));
  }

  @Test
  public void testHeadSet_latestMovedOffVisibleStagedLatest_refusedUnsearched() {
    // A stage that doesn't hide keeps the stored latest visible: refused without a search.
    VersionSetFixture fixture =
        orders(S2)
            .stored(
                S2,
                snapshotVp("2", "C", true),
                VersionSetFixture.inStage(VersionSetFixture.VISIBLE_STAGE))
            .stored(S1, snapshotVp("1", "B", false));
    Assert.assertTrue(ordersRejected(fixture, ordersProposal(S2, S1)));
    Assert.assertEquals(fixture.scrolls(), 0);
  }

  @Test
  public void testHeadSet_latestToHeadWhenOnlySnapshotGone_accepted() {
    VersionSetFixture fixture = orders(S1).indexed(ORDERS, ORDERS_HEAD, S1);
    Assert.assertFalse(ordersRejected(fixture, ordersProposal(S1, ORDERS_HEAD)));
  }

  @Test
  public void testHeadSet_latestToHeadWhenSnapshotsOnlySoftDeleted_refused() {
    VersionSetFixture fixture =
        orders(S2)
            .stored(S2, snapshotVp("2", "C", false), new Status().setRemoved(true))
            .stored(S1, snapshotVp("1", "B", false), new Status().setRemoved(true));
    Assert.assertTrue(ordersRejected(fixture, ordersProposal(S2, ORDERS_HEAD)));
  }
}
