package com.linkedin.metadata.entity.versioning.snapshot;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.authorization.config.ViewAuthorizationConfiguration;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.entity.versioning.ResolvedVersion;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.Set;
import org.testng.annotations.Test;

public class VersionSnapshotVisibilityTest {

  private static final Urn LIVE =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,db.live,PROD)");
  private static final Urn SNAPSHOT =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,db.live~1,PROD)");

  private static OperationContext contextDenying(final Set<Urn> denied, final boolean viewAuth) {
    final Authorizer authorizer = mock(Authorizer.class);
    when(authorizer.authorize(any(AuthorizationRequest.class)))
        .thenAnswer(
            inv -> {
              final AuthorizationRequest request = inv.getArgument(0);
              final boolean isDenied =
                  request
                      .getResourceSpec()
                      .map(
                          spec ->
                              denied.stream().anyMatch(u -> u.toString().equals(spec.getEntity())))
                      .orElse(false);
              return new AuthorizationResult(
                  request,
                  isDenied ? AuthorizationResult.Type.DENY : AuthorizationResult.Type.ALLOW,
                  "");
            });
    final Authentication authentication =
        new Authentication(new Actor(ActorType.USER, "test"), "creds");
    final OperationContext base =
        TestOperationContexts.userContextNoSearchAuthorization(authorizer, authentication);
    return base.toBuilder()
        .operationContextConfig(
            base.getOperationContextConfig().toBuilder()
                .viewAuthorizationConfiguration(
                    ViewAuthorizationConfiguration.builder()
                        .enabled(viewAuth)
                        .effectiveUnrestrictedEntityTypes(Set.of())
                        .build())
                .build())
        .build(base.getSessionAuthentication(), false);
  }

  @Test
  public void testEverythingIsVisibleWhenViewAuthorizationIsOff() {
    final OperationContext ctx = contextDenying(Set.of(LIVE, SNAPSHOT), false);

    assertTrue(VersionSnapshotVisibility.canSee(ctx, LIVE, SNAPSHOT));
  }

  @Test
  public void testAnItemIsHiddenWhenEitherTheLiveUrnOrTheTargetIsDenied() {
    assertFalse(
        VersionSnapshotVisibility.canSee(contextDenying(Set.of(LIVE), true), LIVE, SNAPSHOT));
    assertFalse(
        VersionSnapshotVisibility.canSee(contextDenying(Set.of(SNAPSHOT), true), LIVE, SNAPSHOT));
    assertTrue(VersionSnapshotVisibility.canSee(contextDenying(Set.of(), true), LIVE, SNAPSHOT));
  }

  @Test
  public void testAHiddenVersionLooksLikeAMissingOne() {
    final OperationContext ctx = contextDenying(Set.of(SNAPSHOT), true);

    // A label the caller may not see comes back as a label that does not exist: echoed, no entity.
    assertEquals(
        VersionSnapshotVisibility.visibleOrAbsent(
            ctx, new ResolvedVersion(LIVE, "1", SNAPSHOT), "1"),
        new ResolvedVersion(LIVE, "1", null));
    // A hidden latest snapshot looks like a set with no snapshot yet: latest is HEAD.
    VersionSnapshotMarkers.remember(SNAPSHOT, LIVE);
    try {
      assertEquals(
          VersionSnapshotVisibility.visibleOrAbsent(
              ctx, new ResolvedVersion(LIVE, "1", SNAPSHOT), "latest"),
          new ResolvedVersion(LIVE, "HEAD", LIVE));
    } finally {
      VersionSnapshotMarkers.forget(SNAPSHOT);
    }
  }

  @Test
  public void testAHiddenLatestOfAnAppendOnlySetIsAbsentNotTheMember() {
    // In an append-only set latest is another member, not a snapshot of LIVE: answering HEAD
    // would name LIVE as latest, so the hidden latest resolves to nothing.
    final Urn newerMember =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,db.live_v2,PROD)");
    final OperationContext ctx = contextDenying(Set.of(newerMember), true);

    assertEquals(
        VersionSnapshotVisibility.visibleOrAbsent(
            ctx, new ResolvedVersion(LIVE, "v2", newerMember), "latest"),
        VersionSnapshotVisibility.absent(LIVE));
  }

  @Test
  public void testAHiddenLiveUrnLooksLikeAMissingOne() {
    final OperationContext ctx = contextDenying(Set.of(LIVE), true);

    assertEquals(
        VersionSnapshotVisibility.visibleOrAbsent(
            ctx, new ResolvedVersion(LIVE, "1", SNAPSHOT), "1"),
        VersionSnapshotVisibility.absent(LIVE));
  }

  @Test
  public void testAViewableResolutionIsReturnedUnchanged() {
    final ResolvedVersion resolved = new ResolvedVersion(LIVE, "1", SNAPSHOT);

    assertSame(
        VersionSnapshotVisibility.visibleOrAbsent(contextDenying(Set.of(), true), resolved, "1"),
        resolved);
  }
}
