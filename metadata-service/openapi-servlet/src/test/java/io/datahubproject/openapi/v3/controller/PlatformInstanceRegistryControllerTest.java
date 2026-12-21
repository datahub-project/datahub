package io.datahubproject.openapi.v3.controller;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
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
import com.datahub.authorization.EntityFieldType;
import com.datahub.authorization.EntitySpec;
import com.datahub.authorization.PolicyEngine;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.authorization.ApiGroup;
import com.linkedin.metadata.authorization.ApiOperation;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.connectionregistry.ClaimAuthorizer;
import com.linkedin.metadata.connectionregistry.ClaimChange;
import com.linkedin.metadata.connectionregistry.ClaimIntent;
import com.linkedin.metadata.connectionregistry.ClaimOutcome;
import com.linkedin.metadata.connectionregistry.ClaimRelease;
import com.linkedin.metadata.connectionregistry.ClaimResolution;
import com.linkedin.metadata.connectionregistry.ClaimStatus;
import com.linkedin.metadata.connectionregistry.ClaimTransition;
import com.linkedin.metadata.connectionregistry.ConnectionClaim;
import com.linkedin.metadata.connectionregistry.ConnectionClaimStore;
import com.linkedin.metadata.connectionregistry.PlatformInstanceClaimService;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import com.linkedin.metadata.connectionregistry.RunResult;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.policy.DataHubActorFilter;
import com.linkedin.policy.DataHubPolicyInfo;
import com.linkedin.policy.DataHubResourceFilter;
import com.linkedin.policy.PolicyMatchCondition;
import com.linkedin.policy.PolicyMatchCriterion;
import com.linkedin.policy.PolicyMatchCriterionArray;
import com.linkedin.policy.PolicyMatchFilter;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.openapi.platforminstance.AliasRequest;
import io.datahubproject.openapi.platforminstance.ClaimChangeResponse;
import io.datahubproject.openapi.platforminstance.ConnectionRef;
import io.datahubproject.openapi.platforminstance.PipelineRelease;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots.ClaimListing;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots.ConflictedEntry;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots.Entry;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots.ListedClaim;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots.Snapshot;
import io.datahubproject.openapi.platforminstance.RunReport;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import org.mockito.ArgumentCaptor;
import org.mockito.stubbing.Answer;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.util.ReflectionTestUtils;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class PlatformInstanceRegistryControllerTest {

  private static final ConnectionClaim CLAIM_A = claim("snowflake", 'a', List.of("pipeline"));
  private static final ConnectionClaim CLAIM_B = claim("postgres", 'b', List.of("pipeline"));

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
        list(controller, new MockHttpServletRequest(), "pipeline", null, null, false)
            .getClaims()
            .stream()
            .map(ListedClaim::getUrn)
            .toList(),
        List.of(CLAIM_A.getUrn().toString()));
  }

  @Test
  public void testTheListingSaysWhatConsumersDoWithEachClaim() {
    PlatformInstanceRegistryController controller = controller("lists", resource -> true);

    List<ListedClaim> live =
        list(controller, new MockHttpServletRequest(), null, null, null, false).getClaims();
    List<ListedClaim> all =
        list(controller, new MockHttpServletRequest(), null, null, null, true).getClaims();

    assertEquals(
        live.stream().map(c -> c.getPlatform() + " " + c.getResolution()).toList(),
        List.of("snowflake RESOLVES", "postgres RESOLVES"));
    assertEquals(all.stream().filter(ListedClaim::isRemoved).count(), 1L);
  }

  @Test
  public void testListingRemovedClaimsNeedsManageIngestionBeforeStorageIsRead() {
    // May read each connection by URN, but holds no privilege on the platform.
    PlatformInstanceRegistryController controller =
        controller("reads-only", resource -> !resource.isEmpty());
    ConnectionClaimStore store =
        (ConnectionClaimStore) ReflectionTestUtils.getField(controller, "claimStore");

    ResponseEntity<?> response =
        controller.listClaims(new MockHttpServletRequest(), null, null, null, true);

    assertEquals(response.getStatusCode(), HttpStatus.FORBIDDEN);
    verify(store, never()).loadIncludingRemoved();
  }

  @Test
  public void testOneConnectionIsListedWithoutReadingTheOthers() {
    PlatformInstanceRegistryController controller =
        controller("only-a-by-urn", resource -> resource.equals(CLAIM_A.getUrn().toString()));
    PlatformInstanceRegistryCache cache =
        (PlatformInstanceRegistryCache) ReflectionTestUtils.getField(controller, "registryCache");
    ConnectionClaimStore store =
        (ConnectionClaimStore) ReflectionTestUtils.getField(controller, "claimStore");
    when(store.load(CLAIM_A.getUrn())).thenReturn(CLAIM_A);
    when(store.load(CLAIM_B.getUrn())).thenReturn(CLAIM_B);
    MockHttpServletRequest request = new MockHttpServletRequest();

    ClaimListing a = list(controller, request, null, null, CLAIM_A.getUrn().toString(), false);
    ClaimListing hidden = list(controller, request, null, null, CLAIM_B.getUrn().toString(), false);
    ResponseEntity<?> malformed = controller.listClaims(request, null, null, "not a urn", false);

    assertEquals(a.getClaims().size(), 1);
    assertEquals(hidden.getClaims(), List.of());
    assertEquals(malformed.getStatusCode(), HttpStatus.BAD_REQUEST);
    verify(cache, never()).getClaims();
  }

  @Test
  public void testTheListingNamesTheClaimAnAliasResolvesThrough() {
    ConnectionClaim alias =
        claim("snowflake", 'c', List.of()).toBuilder()
            .aliasOf(CLAIM_A.getUrn())
            .resolution(ClaimResolution.CONFLICTED)
            .build();

    ListedClaim listed =
        PlatformInstanceSnapshots.listing(List.of(alias), null, null, true).getClaims().get(0);

    assertEquals(listed.getAliasOf(), CLAIM_A.getUrn().toString());
    assertEquals(listed.getResolution(), "CONFLICTED");
  }

  @Test
  public void testGrantScopedToOneConnectionReturnsThatClaim() {
    PlatformInstanceRegistryController controller =
        controller("only-a", resource -> resource.equals(CLAIM_A.getUrn().toString()));

    assertEquals(snapshotKeys(controller), List.of("a".repeat(64)));
  }

  @Test
  public void testUnrequestedClaimsAreNotAuthorized() {
    // READ on every connection by URN, but through no policy, so each candidate is checked.
    Predicate<String> byUrn = resource -> !resource.isEmpty();
    List<String> checked = new ArrayList<>();
    controller("snapshot-for-snowflake", byUrn, checked)
        .getSnapshot(new MockHttpServletRequest(), "snowflake", null);
    controller("claims-on-postgres", byUrn, checked)
        .listClaims(new MockHttpServletRequest(), "pipeline", "postgres", null, false);
    controller("claims-of-other-pipeline", byUrn, checked)
        .listClaims(new MockHttpServletRequest(), "other", null, null, false);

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
    ClaimListing hiddenClaims =
        list(controller, new MockHttpServletRequest(), "pipeline", "postgres", null, false);
    ClaimListing noClaims =
        list(controller, new MockHttpServletRequest(), "pipeline", "mysql", null, false);

    assertEquals(hidden, none);
    assertEquals(hiddenClaims, noClaims);
    assertFalse(hidden.isComplete());
    assertEquals(hiddenClaims.getClaims(), List.of());
  }

  @Test
  public void testAPolicyExcludingAConnectionIsNeverComplete() {
    // Same caller and request, with and without the excluded claim in the registry: the flag and
    // the ETag must not tell them apart.
    Set<DataHubPolicyInfo> excludesB =
        Set.of(
            readPolicy(
                new DataHubResourceFilter()
                    .setFilter(
                        filter(
                            EntityFieldType.URN,
                            PolicyMatchCondition.NOT_EQUALS,
                            CLAIM_B.getUrn().toString()))));
    Predicate<String> allowed = resource -> !resource.equals(CLAIM_B.getUrn().toString());

    Snapshot withB =
        controller("excludes-b-with", allowed, new ArrayList<>(), excludesB, CLAIM_A, CLAIM_B)
            .getSnapshot(new MockHttpServletRequest(), "snowflake", null)
            .getBody();
    Snapshot withoutB =
        controller("excludes-b-without", allowed, new ArrayList<>(), excludesB, CLAIM_A)
            .getSnapshot(new MockHttpServletRequest(), "snowflake", null)
            .getBody();

    assertFalse(withB.isComplete());
    assertEquals(withB, withoutB);
  }

  @Test
  public void testReadOnEveryConnectionIsCompleteWithoutPerClaimChecks() {
    List<String> checked = new ArrayList<>();
    for (DataHubResourceFilter resources :
        new DataHubResourceFilter[] {
          null,
          new DataHubResourceFilter()
              .setFilter(
                  filter(
                      EntityFieldType.TYPE,
                      PolicyMatchCondition.EQUALS,
                      DATA_PLATFORM_CONNECTION_ENTITY_NAME))
        }) {
      PlatformInstanceRegistryController controller =
          controller(
              "reads-all-" + (resources == null),
              resource -> true,
              checked,
              Set.of(readPolicy(resources)),
              CLAIM_A,
              CLAIM_B);

      assertTrue(
          controller.getSnapshot(new MockHttpServletRequest(), null, null).getBody().isComplete());
      assertTrue(
          list(controller, new MockHttpServletRequest(), "pipeline", "postgres", null, false)
              .isComplete());
    }
    assertEquals(checked, List.of());
  }

  @Test
  public void testACustomAuthorizerDecidesForTheSystemActorWithoutRevealingHiddenClaims() {
    // The default authorizer is not in the chain, so a custom one decides for the system actor.
    String system = TestOperationContexts.TEST_SYSTEM_AUTH.getActor().getId();
    Snapshot allowed =
        controller(system, resource -> true, new ArrayList<>(), Set.of(), CLAIM_A, CLAIM_B)
            .getSnapshot(new MockHttpServletRequest(), null, null)
            .getBody();
    PlatformInstanceRegistryController deniesB =
        controller(
            system,
            resource -> !resource.equals(CLAIM_B.getUrn().toString()),
            new ArrayList<>(),
            Set.of(),
            CLAIM_A,
            CLAIM_B);
    Snapshot denied = deniesB.getSnapshot(new MockHttpServletRequest(), "postgres", null).getBody();
    Snapshot none = deniesB.getSnapshot(new MockHttpServletRequest(), "mysql", null).getBody();

    assertEquals(allowed.getEntries().size(), 2);
    assertFalse(allowed.isComplete());
    // A denied matching claim and no matching claim give the same body and ETag.
    assertEquals(denied, none);
    assertEquals(denied.getVersion(), none.getVersion());
    assertFalse(denied.isComplete());
  }

  @Test
  public void testTheSystemActorSkipsPerClaimChecksWhenTheDefaultAuthorizerRuns() {
    List<String> checked = new ArrayList<>();
    PlatformInstanceRegistryController controller =
        controller(
            TestOperationContexts.TEST_SYSTEM_AUTH.getActor().getId(),
            resource -> false,
            checked,
            Set.of(),
            CLAIM_A,
            CLAIM_B);
    AuthorizerChain chain =
        (AuthorizerChain) ReflectionTestUtils.getField(controller, "authorizationChain");
    when(chain.isDefaultAuthorizerEnabled()).thenReturn(true);

    Snapshot snapshot = controller.getSnapshot(new MockHttpServletRequest(), null, null).getBody();

    assertTrue(snapshot.isComplete());
    assertEquals(snapshot.getEntries().size(), 2);
    assertEquals(checked, List.of());
  }

  @Test
  public void testAWeakOrListedETagStillGetsNotModified() {
    PlatformInstanceRegistryController controller =
        controller(
            TestOperationContexts.TEST_SYSTEM_AUTH.getActor().getId(),
            resource -> false,
            new ArrayList<>(),
            Set.of(),
            CLAIM_A,
            CLAIM_B);
    AuthorizerChain chain =
        (AuthorizerChain) ReflectionTestUtils.getField(controller, "authorizationChain");
    when(chain.isDefaultAuthorizerEnabled()).thenReturn(true);
    String etag =
        controller.getSnapshot(new MockHttpServletRequest(), null, null).getHeaders().getETag();

    // A compressing proxy weakens the tag it passes on, and a client may send several.
    for (String sent : List.of("W/" + etag, "\"other\", " + etag, "*")) {
      assertEquals(
          controller.getSnapshot(new MockHttpServletRequest(), null, sent).getStatusCode(),
          HttpStatus.NOT_MODIFIED,
          sent);
    }
    // A quoted tag may contain commas and an asterisk; only a bare * is the wildcard.
    for (String sent : List.of("\"other\"", "\"a, *, b\"")) {
      assertEquals(
          controller.getSnapshot(new MockHttpServletRequest(), null, sent).getStatusCode(),
          HttpStatus.OK,
          sent);
    }
  }

  @Test
  public void testOnlyAGrantOnEveryConnectionCoversEveryConnection() {
    DataHubPolicyInfo owners = readPolicy(null);
    owners.setActors(new DataHubActorFilter().setResourceOwners(true));
    DataHubPolicyInfo ownersAndNamedUser = readPolicy(null);
    ownersAndNamedUser.setActors(
        new DataHubActorFilter()
            .setResourceOwners(true)
            .setUsers(new UrnArray(UrnUtils.getUrn("urn:li:corpuser:reader"))));
    DataHubPolicyInfo ownersAndAllUsers = readPolicy(null);
    ownersAndAllUsers.getActors().setResourceOwners(true);
    DataHubPolicyInfo otherType =
        readPolicy(
            new DataHubResourceFilter()
                .setFilter(filter(EntityFieldType.TYPE, PolicyMatchCondition.EQUALS, "dataset")));
    DataHubPolicyInfo byDomain =
        readPolicy(
            new DataHubResourceFilter()
                .setFilter(
                    filter(
                        EntityFieldType.DOMAIN, PolicyMatchCondition.EQUALS, "urn:li:domain:a")));

    assertTrue(
        PolicyEngine.grantsEveryEntityOfType(
            readPolicy(null), DATA_PLATFORM_CONNECTION_ENTITY_NAME));
    assertFalse(PolicyEngine.grantsEveryEntityOfType(owners, DATA_PLATFORM_CONNECTION_ENTITY_NAME));
    assertFalse(
        PolicyEngine.grantsEveryEntityOfType(
            ownersAndNamedUser, DATA_PLATFORM_CONNECTION_ENTITY_NAME));
    // allUsers grants every actor, so the owner flag beside it narrows nothing.
    assertTrue(
        PolicyEngine.grantsEveryEntityOfType(
            ownersAndAllUsers, DATA_PLATFORM_CONNECTION_ENTITY_NAME));
    assertFalse(
        PolicyEngine.grantsEveryEntityOfType(otherType, DATA_PLATFORM_CONNECTION_ENTITY_NAME));
    assertFalse(
        PolicyEngine.grantsEveryEntityOfType(byDomain, DATA_PLATFORM_CONNECTION_ENTITY_NAME));
  }

  @Test
  public void testANarrowedGrantNeverCoversEveryConnection() {
    PolicyMatchFilter typeAndUrn =
        filter(
            EntityFieldType.TYPE,
            PolicyMatchCondition.EQUALS,
            DATA_PLATFORM_CONNECTION_ENTITY_NAME);
    typeAndUrn
        .getCriteria()
        .add(
            new PolicyMatchCriterion()
                .setField(EntityFieldType.URN.name())
                .setCondition(PolicyMatchCondition.EQUALS)
                .setValues(new StringArray(CLAIM_A.getUrn().toString())));
    DataHubPolicyInfo inactive = readPolicy(null).setState(PoliciesConfig.INACTIVE_POLICY_STATE);

    assertFalse(
        PolicyEngine.grantsEveryEntityOfType(
            readPolicy(new DataHubResourceFilter().setFilter(typeAndUrn)),
            DATA_PLATFORM_CONNECTION_ENTITY_NAME));
    assertFalse(
        PolicyEngine.grantsEveryEntityOfType(
            readPolicy(
                new DataHubResourceFilter()
                    .setFilter(
                        filter(
                            EntityFieldType.TYPE,
                            PolicyMatchCondition.NOT_EQUALS,
                            DATA_PLATFORM_CONNECTION_ENTITY_NAME))),
            DATA_PLATFORM_CONNECTION_ENTITY_NAME));
    assertFalse(
        PolicyEngine.grantsEveryEntityOfType(inactive, DATA_PLATFORM_CONNECTION_ENTITY_NAME));
    // The legacy form: a type, and a URN list unless allResources is set.
    assertFalse(
        PolicyEngine.grantsEveryEntityOfType(
            readPolicy(new DataHubResourceFilter().setType("dataset").setAllResources(true)),
            DATA_PLATFORM_CONNECTION_ENTITY_NAME));
    assertFalse(
        PolicyEngine.grantsEveryEntityOfType(
            readPolicy(
                new DataHubResourceFilter()
                    .setType(DATA_PLATFORM_CONNECTION_ENTITY_NAME)
                    .setResources(new StringArray(CLAIM_A.getUrn().toString()))
                    .setAllResources(false)),
            DATA_PLATFORM_CONNECTION_ENTITY_NAME));
    assertTrue(
        PolicyEngine.grantsEveryEntityOfType(
            readPolicy(
                new DataHubResourceFilter()
                    .setType(DATA_PLATFORM_CONNECTION_ENTITY_NAME)
                    .setAllResources(true)),
            DATA_PLATFORM_CONNECTION_ENTITY_NAME));
  }

  @Test
  public void testARunIsReportedAndItsResultReturned() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    RunResult result =
        new RunResult(
            List.of(),
            List.of(new ClaimRelease("urn:li:dataPlatformConnection:x", "released", null)),
            List.of(),
            List.of(),
            List.of(),
            null);
    when(service.reportRun(
            any(OperationContext.class),
            any(ClaimAuthorizer.class),
            anyString(),
            any(List.class),
            anyBoolean(),
            any(),
            any()))
        .thenReturn(result);
    PlatformInstanceRegistryController controller = controller("reports-a-run", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", service);

    ResponseEntity<?> response =
        controller.reportRun(
            new MockHttpServletRequest(),
            new RunReport(
                "pg_recipe",
                true,
                List.of("postgres"),
                List.of(
                    new RunReport.ReportedClaim(
                        "postgres",
                        "postgres://pg.internal:5432",
                        "pg_a",
                        "PROD",
                        List.of("postgres:sysid:1"))),
                1));

    assertEquals(response.getStatusCode(), HttpStatus.OK);
    assertSame(response.getBody(), result);
    ArgumentCaptor<List> intents = ArgumentCaptor.forClass(List.class);
    ArgumentCaptor<Set> platforms = ArgumentCaptor.forClass(Set.class);
    verify(service)
        .reportRun(
            any(OperationContext.class),
            any(ClaimAuthorizer.class),
            eq("pg_recipe"),
            intents.capture(),
            eq(true),
            platforms.capture(),
            eq(1));
    assertEquals(
        intents.getValue(),
        List.of(
            new ClaimIntent(
                UrnUtils.getUrn("urn:li:dataPlatform:postgres"),
                "postgres://pg.internal:5432",
                UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:postgres,pg_a)"),
                "PROD",
                List.of("postgres:sysid:1"))));
    assertEquals(platforms.getValue(), Set.of(UrnUtils.getUrn("urn:li:dataPlatform:postgres")));
  }

  @Test
  public void testAClaimTheCallerMayNotUpdateIsReportedNotWritten() {
    Urn connection = CLAIM_A.getUrn();
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    ArgumentCaptor<ClaimAuthorizer> authorizer = ArgumentCaptor.forClass(ClaimAuthorizer.class);
    ArgumentCaptor<OperationContext> caller = ArgumentCaptor.forClass(OperationContext.class);
    when(service.reportRun(
            caller.capture(),
            authorizer.capture(),
            anyString(),
            any(List.class),
            anyBoolean(),
            any(),
            any()))
        .thenReturn(new RunResult(List.of(), List.of(), List.of(), List.of(), List.of(), null));

    PlatformInstanceRegistryController denied = controller("may-not-update", r -> false);
    ReflectionTestUtils.setField(denied, "claimService", service);
    denied.reportRun(
        new MockHttpServletRequest(), new RunReport("pg_recipe", true, null, List.of(), null));
    assertFalse(authorizer.getValue().mayUpdate(caller.getValue(), connection, true));
    assertFalse(authorizer.getValue().mayUpdate(caller.getValue(), connection, false));

    PlatformInstanceRegistryController allowed =
        controller("may-update", r -> r.equals(connection.toString()));
    ReflectionTestUtils.setField(allowed, "claimService", service);
    allowed.reportRun(
        new MockHttpServletRequest(), new RunReport("pg_recipe", true, null, List.of(), null));
    assertTrue(authorizer.getValue().mayUpdate(caller.getValue(), connection, true));
    assertTrue(authorizer.getValue().mayUpdate(caller.getValue(), connection, false));
  }

  @Test
  public void testARunWithoutAPipelineIs400() {
    EntityService<?> entityService = mock(EntityService.class);
    PlatformInstanceRegistryController controller = controller("no-pipeline", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", claimService(entityService));

    ResponseEntity<?> response =
        controller.reportRun(
            new MockHttpServletRequest(), new RunReport(" ", true, null, List.of(), null));

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    verifyNoInteractions(entityService);
  }

  @Test
  public void testARunWithAMalformedClaimIs400() {
    EntityService<?> entityService = mock(EntityService.class);
    PlatformInstanceRegistryController controller = controller("malformed-run", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", claimService(entityService));
    java.util.List<String> nullFingerprint = new java.util.ArrayList<>();
    nullFingerprint.add(null);

    for (RunReport.ReportedClaim malformed :
        List.of(
            new RunReport.ReportedClaim(null, "postgres://pg.internal:5432", "pg_a", "PROD", null),
            new RunReport.ReportedClaim("postgres", null, "pg_a", "PROD", null),
            new RunReport.ReportedClaim(
                "postgres", "postgres://pg.internal:5432", "pg_a", "PROD", nullFingerprint))) {
      ResponseEntity<?> response =
          controller.reportRun(
              new MockHttpServletRequest(),
              new RunReport("pg_recipe", true, null, List.of(malformed), null));
      assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    }
    verifyNoInteractions(entityService);
  }

  @Test
  public void testAnOversizedOrMalformedRunIs400() {
    EntityService<?> entityService = mock(EntityService.class);
    PlatformInstanceRegistryController controller = controller("oversized-run", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", claimService(entityService));
    RunReport.ReportedClaim claim =
        new RunReport.ReportedClaim(
            "postgres", "postgres://pg.internal:5432", "pg_a", "PROD", null);
    java.util.List<String> nullPlatform = new java.util.ArrayList<>();
    nullPlatform.add(null);

    for (RunReport report :
        List.of(
            new RunReport("p".repeat(2_000), true, null, List.of(claim), null),
            new RunReport("pg_recipe", true, nullPlatform, List.of(claim), null),
            new RunReport(
                "pg_recipe", true, null, java.util.Collections.nCopies(20_000, claim), null),
            new RunReport(
                "pg_recipe",
                true,
                null,
                List.of(
                    new RunReport.ReportedClaim(
                        "postgres",
                        "postgres://pg.internal:5432",
                        "pg_a",
                        "PROD",
                        java.util.Collections.nCopies(1_000, "postgres:sysid:1"))),
                null))) {
      assertEquals(
          controller.reportRun(new MockHttpServletRequest(), report).getStatusCode(),
          HttpStatus.BAD_REQUEST);
    }
    verifyNoInteractions(entityService);
  }

  @Test
  public void testABadRequestSaysWhatIsWrong() {
    PlatformInstanceRegistryController controller = controller("explains-400", r -> true);
    ReflectionTestUtils.setField(
        controller, "claimService", claimService(mock(EntityService.class)));

    ResponseEntity<?> response =
        controller.reportRun(
            new MockHttpServletRequest(), new RunReport(" ", true, null, List.of(), null));

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    assertTrue(response.getBody() instanceof PlatformInstanceRegistryController.BadRequest);
  }

  @Test
  public void testAMalformedManualClaimIs400() {
    EntityService<?> entityService = mock(EntityService.class);
    PlatformInstanceRegistryController controller = controller("malformed-manual", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", claimService(entityService));

    ResponseEntity<?> response =
        controller.claimManually(
            new MockHttpServletRequest(),
            new RunReport.ReportedClaim("postgres", " ", "pg_a", "PROD", List.of()));

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    verifyNoInteractions(entityService);
  }

  private static final RunReport.ReportedClaim MANUAL_CLAIM =
      new RunReport.ReportedClaim(
          "postgres", "postgres://pg.internal:5432", "pg_a", "PROD", List.of());

  @Test
  public void testManualClaimNeedsManageIngestion() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    PlatformInstanceRegistryController controller = controller("no-manage", r -> false);
    ReflectionTestUtils.setField(controller, "claimService", service);

    ResponseEntity<?> response =
        controller.claimManually(new MockHttpServletRequest(), MANUAL_CLAIM);

    assertEquals(response.getStatusCode(), HttpStatus.FORBIDDEN);
    verify(service, never()).claimManually(any(), any(), any());
  }

  @Test
  public void testManualClaimIsWritten() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    ClaimOutcome outcome =
        new ClaimOutcome(
            "postgres://pg.internal:5432", ClaimStatus.WRITTEN, ClaimTransition.MOVE, List.of());
    when(service.claimManually(
            any(OperationContext.class), any(ClaimAuthorizer.class), any(ClaimIntent.class)))
        .thenReturn(new ClaimChange(outcome, CLAIM_B));
    PlatformInstanceRegistryController controller = controller("manages", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", service);

    ResponseEntity<?> response =
        controller.claimManually(new MockHttpServletRequest(), MANUAL_CLAIM);

    assertEquals(response.getStatusCode(), HttpStatus.OK);
    ClaimChangeResponse body = (ClaimChangeResponse) response.getBody();
    assertSame(body.outcome(), outcome);
    assertEquals(body.claim().getUrn(), CLAIM_B.getUrn().toString());
    verify(service)
        .claimManually(
            any(OperationContext.class),
            any(ClaimAuthorizer.class),
            eq(
                new ClaimIntent(
                    UrnUtils.getUrn("urn:li:dataPlatform:postgres"),
                    "postgres://pg.internal:5432",
                    UrnUtils.getUrn(
                        "urn:li:dataPlatformInstance:(urn:li:dataPlatform:postgres,pg_a)"),
                    "PROD",
                    List.of())));
  }

  @Test
  public void testUnclaimNeedsManageIngestion() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    PlatformInstanceRegistryController controller = controller("no-manage-unclaim", r -> false);
    ReflectionTestUtils.setField(controller, "claimService", service);

    ResponseEntity<?> response =
        controller.unclaim(
            new MockHttpServletRequest(), new ConnectionRef(CLAIM_A.getUrn().toString()));

    assertEquals(response.getStatusCode(), HttpStatus.FORBIDDEN);
    verify(service, never()).unclaim(any(), any(), any());
  }

  @Test
  public void testUnclaimOfSomethingOtherThanAConnectionIs400() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    PlatformInstanceRegistryController controller = controller("unclaims-a-dataset", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", service);

    for (String connection :
        new String[] {
          "urn:li:dataset:(urn:li:dataPlatform:postgres,db.t,PROD)", " ", "not a urn"
        }) {
      assertEquals(
          controller
              .unclaim(new MockHttpServletRequest(), new ConnectionRef(connection))
              .getStatusCode(),
          HttpStatus.BAD_REQUEST);
    }
    verify(service, never()).unclaim(any(), any(), any());
  }

  @Test
  public void testReleaseNeedsManageIngestion() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    PlatformInstanceRegistryController controller = controller("no-manage-release", r -> false);
    ReflectionTestUtils.setField(controller, "claimService", service);

    ResponseEntity<?> response =
        controller.releasePipeline(
            new MockHttpServletRequest(),
            new PipelineRelease("pipeline", List.of(CLAIM_A.getUrn().toString()), false));

    assertEquals(response.getStatusCode(), HttpStatus.FORBIDDEN);
    verify(service, never()).releasePipeline(any(), any(), any(), any(), anyBoolean());
  }

  @Test
  public void testReleaseReturnsReleasedAndRetired() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    RunResult result =
        new RunResult(
            List.of(),
            List.of(new ClaimRelease("urn:a", "postgres://a:5432", null)),
            List.of(new ClaimRelease("urn:b", "snowflake://b", null)),
            List.of(),
            List.of(),
            null);
    when(service.releasePipeline(
            any(OperationContext.class),
            any(ClaimAuthorizer.class),
            eq("pipeline"),
            any(),
            anyBoolean()))
        .thenReturn(result);
    PlatformInstanceRegistryController controller = controller("manages-release", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", service);

    ResponseEntity<?> response =
        controller.releasePipeline(
            new MockHttpServletRequest(),
            new PipelineRelease("pipeline", List.of(CLAIM_A.getUrn().toString()), false));

    assertEquals(response.getStatusCode(), HttpStatus.OK);
    assertSame(response.getBody(), result);
    verify(service)
        .releasePipeline(
            any(OperationContext.class),
            any(ClaimAuthorizer.class),
            eq("pipeline"),
            eq(List.of(CLAIM_A.getUrn())),
            eq(false));
  }

  @Test
  public void testReleasingSomethingOtherThanAConnectionIs400() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    PlatformInstanceRegistryController controller = controller("releases-a-dataset", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", service);

    ResponseEntity<?> response =
        controller.releasePipeline(
            new MockHttpServletRequest(),
            new PipelineRelease(
                "pipeline",
                List.of("urn:li:dataset:(urn:li:dataPlatform:postgres,db.t,PROD)"),
                false));

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    verify(service, never()).releasePipeline(any(), any(), any(), any(), anyBoolean());
  }

  @Test
  public void testAReleaseTakesItsPipelineAndDryRunFromTheBody() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    PlatformInstanceRegistryController controller = controller("body-release", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", service);

    controller.releasePipeline(
        new MockHttpServletRequest(), new PipelineRelease("pg recipe/1", null, true));

    verify(service)
        .releasePipeline(
            any(OperationContext.class),
            any(ClaimAuthorizer.class),
            eq("pg recipe/1"),
            eq(null),
            eq(true));
  }

  @Test
  public void testAReleaseWithoutAPipelineIs400() {
    EntityService<?> entityService = mock(EntityService.class);
    PlatformInstanceRegistryController controller = controller("no-pipeline", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", claimService(entityService));

    for (PipelineRelease release :
        List.of(
            new PipelineRelease(" ", null, false),
            new PipelineRelease("x".repeat(2_000), null, false),
            new PipelineRelease("pipeline", List.of("urn:li:dataset:x"), false))) {
      assertEquals(
          controller.releasePipeline(new MockHttpServletRequest(), release).getStatusCode(),
          HttpStatus.BAD_REQUEST);
    }
    verifyNoInteractions(entityService);
  }

  private static final AliasRequest ALIAS =
      new AliasRequest("postgres", "postgres://pg-lb.internal:5432", CLAIM_B.getUrn().toString());

  @Test
  public void testAliasesNeedManageIngestion() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    PlatformInstanceRegistryController controller = controller("no-manage-alias", r -> false);
    ReflectionTestUtils.setField(controller, "claimService", service);

    assertEquals(
        controller.addAlias(new MockHttpServletRequest(), ALIAS).getStatusCode(),
        HttpStatus.FORBIDDEN);
    assertEquals(
        controller
            .removeAlias(
                new MockHttpServletRequest(), new ConnectionRef(CLAIM_A.getUrn().toString()))
            .getStatusCode(),
        HttpStatus.FORBIDDEN);
    verify(service, never()).addAlias(any(), any(), any(), any(), any());
    verify(service, never()).removeAlias(any(), any(), any());
  }

  @Test
  public void testAnAliasIsWritten() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    ClaimOutcome outcome =
        new ClaimOutcome(
            "postgres://pg-lb.internal:5432",
            ClaimStatus.WRITTEN,
            ClaimTransition.CREATE,
            List.of());
    when(service.addAlias(any(), any(), any(), any(), any()))
        .thenReturn(new ClaimChange(outcome, null));
    PlatformInstanceRegistryController controller = controller("manages-alias", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", service);

    ResponseEntity<?> response = controller.addAlias(new MockHttpServletRequest(), ALIAS);

    assertEquals(response.getStatusCode(), HttpStatus.OK);
    assertSame(((ClaimChangeResponse) response.getBody()).outcome(), outcome);
    verify(service)
        .addAlias(
            any(OperationContext.class),
            any(ClaimAuthorizer.class),
            eq(UrnUtils.getUrn("urn:li:dataPlatform:postgres")),
            eq("postgres://pg-lb.internal:5432"),
            eq(CLAIM_B.getUrn()));
  }

  @Test
  public void testAnAliasOfSomethingOtherThanAConnectionIs400() {
    EntityService<?> entityService = mock(EntityService.class);
    PlatformInstanceRegistryController controller = controller("aliases-a-dataset", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", claimService(entityService));

    assertEquals(
        controller
            .addAlias(
                new MockHttpServletRequest(),
                new AliasRequest(
                    "postgres",
                    "postgres://pg-lb.internal:5432",
                    "urn:li:dataset:(urn:li:dataPlatform:postgres,db.t,PROD)"))
            .getStatusCode(),
        HttpStatus.BAD_REQUEST);
    assertEquals(
        controller
            .addAlias(
                new MockHttpServletRequest(),
                new AliasRequest("postgres", " ", CLAIM_B.getUrn().toString()))
            .getStatusCode(),
        HttpStatus.BAD_REQUEST);
    verifyNoInteractions(entityService);
  }

  /** An active policy granting every privilege READ on a connection needs. */
  private static DataHubPolicyInfo readPolicy(DataHubResourceFilter resources) {
    List<String> privileges =
        AuthUtil.lookupAPIPrivilege(
                ApiGroup.ENTITY, ApiOperation.READ, DATA_PLATFORM_CONNECTION_ENTITY_NAME)
            .get(0)
            .stream()
            .map(PoliciesConfig.Privilege::getType)
            .toList();
    DataHubPolicyInfo policy =
        new DataHubPolicyInfo()
            .setDisplayName("read")
            .setType(PoliciesConfig.METADATA_POLICY_TYPE)
            .setState(PoliciesConfig.ACTIVE_POLICY_STATE)
            .setPrivileges(new StringArray(privileges))
            .setActors(new DataHubActorFilter().setAllUsers(true))
            .setEditable(true);
    return resources == null ? policy : policy.setResources(resources);
  }

  private static PolicyMatchFilter filter(
      EntityFieldType field, PolicyMatchCondition condition, String value) {
    return new PolicyMatchFilter()
        .setCriteria(
            new PolicyMatchCriterionArray(
                new PolicyMatchCriterion()
                    .setField(field.name())
                    .setCondition(condition)
                    .setValues(new StringArray(value))));
  }

  private static ConnectionClaim.Participant participant(String pipeline, boolean holds) {
    return new ConnectionClaim.Participant(
        pipeline, holds ? "core" : null, "PROD", List.of(), "urn:li:corpuser:ingestion", 0L, holds);
  }

  private static ConnectionClaim claim(String platform, char key, List<String> holders) {
    return ConnectionClaim.builder()
        .urn(UrnUtils.getUrn("urn:li:dataPlatformConnection:" + String.valueOf(key).repeat(64)))
        .platform(platform)
        .instance("core")
        .env("PROD")
        .participants(holders.stream().map(h -> participant(h, true)).toList())
        .normalizerVersion(1)
        .build();
  }

  @Test
  public void testVersionIsStableAcrossOrderAndChangesWithContent() {
    Entry a = Entry.builder().platform("snowflake").key("a").instance("prod_a").env("PROD").build();
    Entry b = Entry.builder().platform("postgres").key("b").instance(null).env("DEV").build();

    Snapshot first = PlatformInstanceSnapshots.buildSnapshot(List.of(a, b), List.of(), true);
    Snapshot reordered = PlatformInstanceSnapshots.buildSnapshot(List.of(b, a), List.of(), true);
    Snapshot changed =
        PlatformInstanceSnapshots.buildSnapshot(
            List.of(a, Entry.builder().platform("postgres").key("b").instance("pg").build()),
            List.of(),
            true);

    assertEquals(first.getVersion(), reordered.getVersion());
    assertEquals(first.getEntries(), reordered.getEntries());
    assertNotEquals(first.getVersion(), changed.getVersion());
    // A producer rebuilding its claim with new key rules changes what clients warn about.
    assertNotEquals(
        first.getVersion(),
        PlatformInstanceSnapshots.buildSnapshot(
                List.of(
                    Entry.builder()
                        .platform("snowflake")
                        .key("a")
                        .instance("prod_a")
                        .env("PROD")
                        .normalizerVersion(2)
                        .build(),
                    b),
                List.of(),
                true)
            .getVersion());
    assertNotEquals(
        first.getVersion(),
        PlatformInstanceSnapshots.buildSnapshot(List.of(a, b), List.of(), false).getVersion());
  }

  @Test
  public void testSnapshotIsBuiltOncePerCacheRefreshAndFilter() {
    PlatformInstanceSnapshots snapshots = new PlatformInstanceSnapshots();
    List<ConnectionClaim> claims =
        List.of(claim("snowflake", 'a', List.of()), claim("postgres", 'b', List.of()));
    List<ConnectionClaim> refreshed = List.copyOf(new ArrayList<>(claims));

    Snapshot all = snapshots.snapshotFor(claims, null);

    assertSame(snapshots.snapshotFor(claims, null), all);
    assertEquals(snapshots.snapshotFor(claims, Set.of("postgres")).getEntries().size(), 1);
    assertNotSame(snapshots.snapshotFor(refreshed, null), all);
  }

  @Test
  public void testSnapshotEntriesAreHashedKeysFilteredByPlatform() {
    List<ConnectionClaim> claims =
        List.of(claim("snowflake", 'a', List.of()), claim("postgres", 'b', List.of()));

    List<Entry> entries = PlatformInstanceSnapshots.toEntries(claims, Set.of("postgres"));

    assertEquals(
        entries,
        List.of(
            Entry.builder()
                .platform("postgres")
                .key("b".repeat(64))
                .instance("core")
                .env("PROD")
                .normalizerVersion(1)
                .build()));
  }

  @Test
  public void testConflictedClaimIsLeftOutOfTheSnapshotButListedForItsPipelines() {
    ConnectionClaim conflicted =
        claim("postgres", 'c', List.of("pg-core")).toBuilder()
            .participants(List.of(participant("pg-core", true), participant("pg-adhoc", false)))
            .resolution(ClaimResolution.CONFLICTED)
            .dispute("they disagree")
            .build();
    List<ConnectionClaim> claims = List.of(claim("postgres", 'b', List.of("pg-core")), conflicted);

    List<Entry> entries = PlatformInstanceSnapshots.toEntries(claims, null);
    List<ListedClaim> adhoc =
        PlatformInstanceSnapshots.listing(claims, "pg-adhoc", null, true).getClaims();

    assertEquals(entries.stream().map(Entry::getKey).toList(), List.of("b".repeat(64)));
    // Listed apart, so a consumer can say why the connection did not resolve.
    assertEquals(
        PlatformInstanceSnapshots.toConflicted(claims, null).stream()
            .map(c -> c.getKey() + " " + c.getDispute())
            .toList(),
        List.of("c".repeat(64) + " they disagree"));
    Snapshot without = PlatformInstanceSnapshots.buildSnapshot(entries, List.of(), true);
    Snapshot with =
        PlatformInstanceSnapshots.buildSnapshot(
            entries, PlatformInstanceSnapshots.toConflicted(claims, null), true);
    assertNotEquals(with.getVersion(), without.getVersion());
    // The disagreeing pipeline still finds it, so it can leave the conflict when it stops.
    assertEquals(
        adhoc.stream().map(ListedClaim::getUrn).toList(),
        List.of("urn:li:dataPlatformConnection:" + "c".repeat(64)));
  }

  @Test
  public void testWithdrawnClaimIsLeftOutOfTheSnapshot() {
    // The recipe that held it dropped its platform_instance: it resolves like no claim, so it
    // must not replace or drift against a consumer's configured instance.
    ConnectionClaim withdrawn =
        claim("postgres", 'w', List.of("pg-core")).toBuilder()
            .instance(null)
            .state("RETIRED")
            .resolution(ClaimResolution.WITHDRAWN)
            .build();
    List<ConnectionClaim> claims = List.of(claim("postgres", 'b', List.of("pg-core")), withdrawn);

    assertEquals(
        PlatformInstanceSnapshots.toEntries(claims, null).stream().map(Entry::getKey).toList(),
        List.of("b".repeat(64)));
    assertEquals(PlatformInstanceSnapshots.toConflicted(claims, null), List.of());
  }

  @Test
  public void testDisputedClaimThatResolvesCarriesWhoDisagrees() {
    ConnectionClaim disputed =
        claim("postgres", 'd', List.of("pg-core")).toBuilder()
            .participants(List.of(participant("pg-core", true), participant("pg-adhoc", false)))
            .dispute("they disagree")
            .resolution(ClaimResolution.RESOLVES_DISPUTED)
            .build();
    List<ConnectionClaim> claims = List.of(claim("postgres", 'b', List.of("pg-core")), disputed);

    List<Entry> entries = PlatformInstanceSnapshots.toEntries(claims, null);

    // Still served, so working lineage keeps resolving; only the disputed one says why.
    assertEquals(entries.size(), 2);
    assertEquals(entries.get(0).getDispute(), null);
    assertEquals(entries.get(1).getDispute(), "they disagree");
    assertNotEquals(
        PlatformInstanceSnapshots.buildSnapshot(entries, List.of(), true).getVersion(),
        PlatformInstanceSnapshots.buildSnapshot(
                PlatformInstanceSnapshots.toEntries(
                    List.of(
                        claim("postgres", 'b', List.of("pg-core")),
                        claim("postgres", 'd', List.of("pg-core"))),
                    null),
                List.of(),
                true)
            .getVersion());
  }

  @Test
  public void testDifferentConflictDetailsNeverShareAVersion() {
    ConflictedEntry joined =
        ConflictedEntry.builder().platform("postgres").key("k").dispute("one, two").build();
    ConflictedEntry split =
        ConflictedEntry.builder().platform("postgres").key("k").dispute("one").build();

    assertNotEquals(
        PlatformInstanceSnapshots.buildSnapshot(List.of(), List.of(joined), true).getVersion(),
        PlatformInstanceSnapshots.buildSnapshot(List.of(), List.of(split), true).getVersion());
  }

  @Test
  public void testClaimedByListsOnlyThatPipelinesConnections() {
    List<ConnectionClaim> claims =
        List.of(
            claim("mysql", 'a', List.of("mysql-core", "mysql-replica")),
            claim("mysql", 'b', List.of("mysql-replica")),
            claim("postgres", 'c', List.of("mysql-core")));

    List<ListedClaim> all =
        PlatformInstanceSnapshots.listing(claims, "mysql-core", null, true).getClaims();
    List<ListedClaim> mysqlOnly =
        PlatformInstanceSnapshots.listing(claims, "mysql-core", Set.of("mysql"), true).getClaims();

    assertEquals(all.stream().map(ListedClaim::getPlatform).toList(), List.of("mysql", "postgres"));
    assertEquals(mysqlOnly.size(), 1);
    assertEquals(mysqlOnly.get(0).getUrn(), "urn:li:dataPlatformConnection:" + "a".repeat(64));
  }

  private static ClaimListing list(
      PlatformInstanceRegistryController controller,
      MockHttpServletRequest request,
      String pipeline,
      String platforms,
      String connection,
      boolean includeRemoved) {
    return (ClaimListing)
        controller.listClaims(request, pipeline, platforms, connection, includeRemoved).getBody();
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
    return controller(actor, allowed, checked, Set.of(), CLAIM_A, CLAIM_B);
  }

  /** As above, with the caller's policies and the registry's claims. */
  private static PlatformInstanceRegistryController controller(
      String actor,
      Predicate<String> allowed,
      List<String> checked,
      Set<DataHubPolicyInfo> policies,
      ConnectionClaim... claims) {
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
    // The session resolves the caller's policies once, through the authorizer.
    when(authorizer.getActorPolicies(
            any(Urn.class), any(), any(), any(), any(OperationContext.class)))
        .thenReturn(policies);
    when(authorizer.getActorPolicies(any(Urn.class), any(), any())).thenReturn(policies);
    when(cache.getClaims()).thenReturn(List.of(claims));
    ConnectionClaimStore store = mock(ConnectionClaimStore.class);
    when(store.loadIncludingRemoved())
        .thenReturn(
            java.util.stream.Stream.concat(
                    java.util.Arrays.stream(claims),
                    java.util.stream.Stream.of(
                        claim("mysql", 'd', List.of("pipeline")).toBuilder().removed(true).build()))
                .toList());

    PlatformInstanceRegistryController controller = new PlatformInstanceRegistryController();
    ReflectionTestUtils.setField(controller, "registryCache", cache);
    ReflectionTestUtils.setField(controller, "claimStore", store);
    ReflectionTestUtils.setField(controller, "authorizationChain", authorizer);
    ReflectionTestUtils.setField(
        controller,
        "systemOperationContext",
        TestOperationContexts.systemContextNoSearchAuthorization());
    return controller;
  }

  /** The real service, for requests it must refuse before it reads storage. */
  private static PlatformInstanceClaimService claimService(EntityService<?> entityService) {
    return new PlatformInstanceClaimService(
        TestOperationContexts.systemContextNoSearchAuthorization(),
        entityService,
        mock(ConnectionClaimStore.class),
        mock(PlatformInstanceRegistryCache.class),
        (platform, namespace) -> true);
  }

  private static void setRestApiAuthorizationEnabled(boolean enabled) throws Exception {
    Field field = AuthUtil.class.getDeclaredField("isRestApiAuthorizationEnabled");
    field.setAccessible(true);
    field.setBoolean(null, enabled);
  }
}
