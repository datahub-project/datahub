package io.datahubproject.openapi.v3.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.authorization.AuthorizerChain;
import com.datahub.authorization.EntitySpec;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache.Claim;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.openapi.v3.controller.PlatformInstanceRegistryController.ClaimedConnection;
import io.datahubproject.openapi.v3.controller.PlatformInstanceRegistryController.ClaimedConnections;
import io.datahubproject.openapi.v3.controller.PlatformInstanceRegistryController.Entry;
import io.datahubproject.openapi.v3.controller.PlatformInstanceRegistryController.Snapshot;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import org.mockito.stubbing.Answer;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.util.ReflectionTestUtils;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class PlatformInstanceRegistryControllerTest {

  private static final Claim CLAIM_A = claim("snowflake", 'a', List.of("pipeline"));
  private static final Claim CLAIM_B = claim("postgres", 'b', List.of("pipeline"));

  private boolean previousRestApiAuthorization;

  @BeforeMethod
  public void enableRestApiAuthorization() throws Exception {
    // The flag is static and shared by every test class in this JVM, so restore it afterwards.
    previousRestApiAuthorization = AuthUtil.isRestApiAuthorizationEnabled();
    setRestApiAuthorizationEnabled(true);
  }

  @AfterMethod(alwaysRun = true)
  public void restoreRestApiAuthorization() throws Exception {
    setRestApiAuthorizationEnabled(previousRestApiAuthorization);
    AuthenticationContext.remove();
  }

  @Test
  public void testPolicyExcludingAConnectionHidesItsClaim() {
    PlatformInstanceRegistryController controller =
        controller("excludes-b", resource -> !resource.equals(CLAIM_B.getUrn().toString()));

    assertEquals(snapshotKeys(controller), List.of("a".repeat(64)));
    assertEquals(
        controller
            .getClaimedConnections(new MockHttpServletRequest(), "pipeline", null)
            .getBody()
            .getConnections()
            .stream()
            .map(ClaimedConnection::getUrn)
            .toList(),
        List.of(CLAIM_A.getUrn().toString()));
  }

  @Test
  public void testGrantScopedToOneConnectionReturnsThatClaim() {
    PlatformInstanceRegistryController controller =
        controller("only-a", resource -> resource.equals(CLAIM_A.getUrn().toString()));

    assertEquals(snapshotKeys(controller), List.of("a".repeat(64)));
  }

  @Test
  public void testUnrequestedClaimsAreNotAuthorized() {
    // READ on every connection by URN but not on the type, so no registry-wide check runs.
    Predicate<String> byUrn = resource -> !resource.isEmpty();
    List<String> checked = new ArrayList<>();
    controller("snapshot-for-snowflake", byUrn, checked)
        .getSnapshot(new MockHttpServletRequest(), "snowflake", null);
    controller("claims-on-postgres", byUrn, checked)
        .getClaimedConnections(new MockHttpServletRequest(), "pipeline", "postgres");
    controller("claims-of-other-pipeline", byUrn, checked)
        .getClaimedConnections(new MockHttpServletRequest(), "other", null);

    assertEquals(checked, List.of(CLAIM_A.getUrn().toString(), CLAIM_B.getUrn().toString()));
  }

  @Test
  public void testHiddenClaimsAreLeftOutAndTheFlagSaysNothingAboutThem() {
    // The caller may read A only. Asking for B's platform, which has a hidden claim, and for a
    // platform with no claim at all gives the same answer: a 200 that may be missing claims.
    PlatformInstanceRegistryController controller =
        controller("only-a-asks-for-b", resource -> resource.equals(CLAIM_A.getUrn().toString()));

    Snapshot hidden =
        controller.getSnapshot(new MockHttpServletRequest(), "postgres", null).getBody();
    Snapshot none = controller.getSnapshot(new MockHttpServletRequest(), "mysql", null).getBody();
    ClaimedConnections hiddenClaims =
        controller
            .getClaimedConnections(new MockHttpServletRequest(), "pipeline", "postgres")
            .getBody();
    ClaimedConnections noClaims =
        controller
            .getClaimedConnections(new MockHttpServletRequest(), "pipeline", "mysql")
            .getBody();

    assertEquals(hidden, none);
    assertEquals(hiddenClaims, noClaims);
    assertFalse(hidden.isComplete());
    assertEquals(hiddenClaims.getConnections(), List.of());
  }

  @Test
  public void testAPolicyExcludingAConnectionIsNeverComplete() {
    // The type check passes for a policy that excludes B, but B is hidden, whichever platform is
    // asked for.
    PlatformInstanceRegistryController controller =
        controller(
            "excludes-b-complete", resource -> !resource.equals(CLAIM_B.getUrn().toString()));

    Snapshot snowflake =
        controller.getSnapshot(new MockHttpServletRequest(), "snowflake", null).getBody();
    Snapshot postgres =
        controller.getSnapshot(new MockHttpServletRequest(), "postgres", null).getBody();

    assertEquals(snowflake.getEntries().size(), 1);
    assertFalse(snowflake.isComplete());
    assertFalse(postgres.isComplete());
  }

  @Test
  public void testReadOnTheWholeTypeIsComplete() {
    PlatformInstanceRegistryController controller = controller("reads-all", resource -> true);

    assertTrue(
        controller.getSnapshot(new MockHttpServletRequest(), null, null).getBody().isComplete());
  }

  private static Claim claim(String platform, char key, List<String> claimedBy) {
    return Claim.builder()
        .urn(UrnUtils.getUrn("urn:li:dataPlatformConnection:" + String.valueOf(key).repeat(64)))
        .platform(platform)
        .instance("core")
        .env("PROD")
        .claimedBy(claimedBy)
        .build();
  }

  @Test
  public void testVersionIsStableAcrossOrderAndChangesWithContent() {
    Entry a = Entry.builder().platform("snowflake").key("a").instance("prod_a").env("PROD").build();
    Entry b = Entry.builder().platform("postgres").key("b").instance(null).env("DEV").build();

    Snapshot first = PlatformInstanceRegistryController.buildSnapshot(List.of(a, b), true);
    Snapshot reordered = PlatformInstanceRegistryController.buildSnapshot(List.of(b, a), true);
    Snapshot changed =
        PlatformInstanceRegistryController.buildSnapshot(
            List.of(a, Entry.builder().platform("postgres").key("b").instance("pg").build()), true);

    assertEquals(first.getVersion(), reordered.getVersion());
    assertEquals(first.getEntries(), reordered.getEntries());
    assertNotEquals(first.getVersion(), changed.getVersion());
    assertNotEquals(
        first.getVersion(),
        PlatformInstanceRegistryController.buildSnapshot(List.of(a, b), false).getVersion());
  }

  @Test
  public void testSnapshotIsBuiltOncePerCacheRefreshAndFilter() {
    PlatformInstanceRegistryController controller = new PlatformInstanceRegistryController();
    List<Claim> claims =
        List.of(claim("snowflake", 'a', List.of()), claim("postgres", 'b', List.of()));
    List<Claim> refreshed = List.copyOf(new ArrayList<>(claims));

    Snapshot all = controller.snapshotFor(claims, null);

    assertSame(controller.snapshotFor(claims, null), all);
    assertEquals(controller.snapshotFor(claims, Set.of("postgres")).getEntries().size(), 1);
    assertNotSame(controller.snapshotFor(refreshed, null), all);
  }

  @Test
  public void testSnapshotEntriesAreHashedKeysFilteredByPlatform() {
    List<Claim> claims =
        List.of(claim("snowflake", 'a', List.of()), claim("postgres", 'b', List.of()));

    List<Entry> entries = PlatformInstanceRegistryController.toEntries(claims, Set.of("postgres"));

    assertEquals(
        entries,
        List.of(
            Entry.builder()
                .platform("postgres")
                .key("b".repeat(64))
                .instance("core")
                .env("PROD")
                .build()));
  }

  @Test
  public void testClaimedByListsOnlyThatPipelinesConnections() {
    List<Claim> claims =
        List.of(
            claim("mysql", 'a', List.of("mysql-core", "mysql-replica")),
            claim("mysql", 'b', List.of("mysql-replica")),
            claim("postgres", 'c', List.of("mysql-core")));

    List<ClaimedConnection> all =
        PlatformInstanceRegistryController.claimedBy(claims, "mysql-core", null, true)
            .getConnections();
    List<ClaimedConnection> mysqlOnly =
        PlatformInstanceRegistryController.claimedBy(claims, "mysql-core", Set.of("mysql"), true)
            .getConnections();

    assertEquals(
        all.stream().map(ClaimedConnection::getPlatform).toList(), List.of("mysql", "postgres"));
    assertEquals(mysqlOnly.size(), 1);
    assertEquals(mysqlOnly.get(0).getUrn(), "urn:li:dataPlatformConnection:" + "a".repeat(64));
  }

  private static List<String> snapshotKeys(PlatformInstanceRegistryController controller) {
    return controller
        .getSnapshot(new MockHttpServletRequest(), null, null)
        .getBody()
        .getEntries()
        .stream()
        .map(Entry::getKey)
        .toList();
  }

  /**
   * A controller over claims A and B whose authorizer allows READ on the resources {@code allowed}
   * accepts. An entity type check carries an empty resource. Decisions are cached per session
   * actor, so each test runs as its own actor.
   */
  private static PlatformInstanceRegistryController controller(
      String actor, Predicate<String> allowed) {
    return controller(actor, allowed, new ArrayList<>());
  }

  /** As above, adding each connection URN the authorizer is asked about to {@code checked}. */
  private static PlatformInstanceRegistryController controller(
      String actor, Predicate<String> allowed, List<String> checked) {
    AuthenticationContext.setAuthentication(
        new Authentication(new Actor(ActorType.USER, actor), ""));
    AuthorizerChain authorizer = mock(AuthorizerChain.class);
    Answer<AuthorizationResult> answer =
        invocation -> {
          AuthorizationRequest request = invocation.getArgument(0);
          String resource = request.getResourceSpec().map(EntitySpec::getEntity).orElse("");
          if (!resource.isEmpty()) {
            checked.add(resource);
          }
          return new AuthorizationResult(
              request,
              allowed.test(resource)
                  ? AuthorizationResult.Type.ALLOW
                  : AuthorizationResult.Type.DENY,
              "");
        };
    when(authorizer.authorize(any(AuthorizationRequest.class))).thenAnswer(answer);
    when(authorizer.authorize(
            any(AuthorizationRequest.class), any(Map.class), any(OperationContext.class)))
        .thenAnswer(answer);
    PlatformInstanceRegistryCache cache = mock(PlatformInstanceRegistryCache.class);
    when(cache.getClaims()).thenReturn(List.of(CLAIM_A, CLAIM_B));

    PlatformInstanceRegistryController controller = new PlatformInstanceRegistryController();
    ReflectionTestUtils.setField(controller, "registryCache", cache);
    ReflectionTestUtils.setField(controller, "authorizationChain", authorizer);
    ReflectionTestUtils.setField(
        controller,
        "systemOperationContext",
        TestOperationContexts.systemContextNoSearchAuthorization());
    return controller;
  }

  private static void setRestApiAuthorizationEnabled(boolean enabled) throws Exception {
    Field field = AuthUtil.class.getDeclaredField("isRestApiAuthorizationEnabled");
    field.setAccessible(true);
    field.setBoolean(null, enabled);
  }
}
