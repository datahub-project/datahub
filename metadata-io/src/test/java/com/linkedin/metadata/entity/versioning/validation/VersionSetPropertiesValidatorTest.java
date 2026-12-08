package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datahub.context.OperationFingerprint;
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
    when(patch.getChangeType()).thenReturn(ChangeType.PATCH);
    when(patch.applyPatch(any(), any())).thenReturn(patched);

    Assert.assertTrue(
        VersionSetPropertiesValidator.validateLatestProposals(
                OperationFingerprint.EMPTY, List.of(patch), retrieverContext)
            .findAny()
            .isPresent());
  }
}
