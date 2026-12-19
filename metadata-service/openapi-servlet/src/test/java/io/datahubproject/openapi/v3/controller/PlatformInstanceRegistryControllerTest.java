package io.datahubproject.openapi.v3.controller;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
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
import com.linkedin.metadata.connectionregistry.ClaimIntent;
import com.linkedin.metadata.connectionregistry.ClaimOutcome;
import com.linkedin.metadata.connectionregistry.PlatformInstanceClaimService;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache.Claim;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache.Resolution;
import com.linkedin.metadata.connectionregistry.RunResult;
import com.linkedin.policy.DataHubActorFilter;
import com.linkedin.policy.DataHubPolicyInfo;
import com.linkedin.policy.DataHubResourceFilter;
import com.linkedin.policy.PolicyMatchCondition;
import com.linkedin.policy.PolicyMatchCriterion;
import com.linkedin.policy.PolicyMatchCriterionArray;
import com.linkedin.policy.PolicyMatchFilter;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.openapi.platforminstance.AliasRequest;
import io.datahubproject.openapi.platforminstance.ConnectionRef;
import io.datahubproject.openapi.platforminstance.PipelineRelease;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots.ClaimedConnection;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots.ClaimedConnections;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots.ConflictedEntry;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots.Entry;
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
    // READ on every connection by URN, but through no policy, so each candidate is checked.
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
          controller
              .getClaimedConnections(new MockHttpServletRequest(), "pipeline", "postgres")
              .getBody()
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

  /** An active policy granting every privilege READ on a connection needs. */
  @Test
  public void testARunIsReportedAndItsResultReturned() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    RunResult result =
        new RunResult(List.of(), List.of("released"), List.of(), List.of(), List.of(), null);
    when(service.reportRun(
            any(OperationContext.class),
            any(ClaimAuthorizer.class),
            anyString(),
            any(List.class),
            anyBoolean(),
            any()))
        .thenReturn(result);
    PlatformInstanceRegistryController controller = controller("reports-a-run", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", service);

    ResponseEntity<RunResult> response =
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
                        List.of("postgres:sysid:1")))));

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
            platforms.capture());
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
            any()))
        .thenReturn(new RunResult(List.of(), List.of(), List.of(), List.of(), List.of(), null));

    PlatformInstanceRegistryController denied = controller("may-not-update", r -> false);
    ReflectionTestUtils.setField(denied, "claimService", service);
    denied.reportRun(
        new MockHttpServletRequest(), new RunReport("pg_recipe", true, null, List.of()));
    assertFalse(authorizer.getValue().mayUpdate(caller.getValue(), connection, true));
    assertFalse(authorizer.getValue().mayUpdate(caller.getValue(), connection, false));

    PlatformInstanceRegistryController allowed =
        controller("may-update", r -> r.equals(connection.toString()));
    ReflectionTestUtils.setField(allowed, "claimService", service);
    allowed.reportRun(
        new MockHttpServletRequest(), new RunReport("pg_recipe", true, null, List.of()));
    assertTrue(authorizer.getValue().mayUpdate(caller.getValue(), connection, true));
    assertTrue(authorizer.getValue().mayUpdate(caller.getValue(), connection, false));
  }

  @Test
  public void testARunWithoutAPipelineIs400() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    PlatformInstanceRegistryController controller = controller("no-pipeline", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", service);

    ResponseEntity<RunResult> response =
        controller.reportRun(
            new MockHttpServletRequest(), new RunReport(" ", true, null, List.of()));

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    verify(service, never())
        .reportRun(any(), any(), anyString(), any(List.class), anyBoolean(), any());
  }

  @Test
  public void testARunWithAMalformedClaimIs400() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    PlatformInstanceRegistryController controller = controller("malformed-run", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", service);
    java.util.List<String> nullFingerprint = new java.util.ArrayList<>();
    nullFingerprint.add(null);

    for (RunReport.ReportedClaim malformed :
        List.of(
            new RunReport.ReportedClaim(null, "postgres://pg.internal:5432", "pg_a", "PROD", null),
            new RunReport.ReportedClaim("postgres", null, "pg_a", "PROD", null),
            new RunReport.ReportedClaim(
                "postgres", "postgres://pg.internal:5432", "pg_a", "PROD", nullFingerprint))) {
      ResponseEntity<RunResult> response =
          controller.reportRun(
              new MockHttpServletRequest(),
              new RunReport("pg_recipe", true, null, List.of(malformed)));
      assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    }
    verify(service, never())
        .reportRun(any(), any(), anyString(), any(List.class), anyBoolean(), any());
  }

  @Test
  public void testAMalformedManualClaimIs400() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    PlatformInstanceRegistryController controller = controller("malformed-manual", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", service);

    ResponseEntity<ClaimOutcome> response =
        controller.claimManually(
            new MockHttpServletRequest(),
            new RunReport.ReportedClaim("postgres", " ", "pg_a", "PROD", List.of()));

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    verify(service, never()).claimManually(any(), any(), any());
  }

  private static final RunReport.ReportedClaim MANUAL_CLAIM =
      new RunReport.ReportedClaim(
          "postgres", "postgres://pg.internal:5432", "pg_a", "PROD", List.of());

  @Test
  public void testManualClaimNeedsManageIngestion() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    PlatformInstanceRegistryController controller = controller("no-manage", r -> false);
    ReflectionTestUtils.setField(controller, "claimService", service);

    ResponseEntity<ClaimOutcome> response =
        controller.claimManually(new MockHttpServletRequest(), MANUAL_CLAIM);

    assertEquals(response.getStatusCode(), HttpStatus.FORBIDDEN);
    verify(service, never()).claimManually(any(), any(), any());
  }

  @Test
  public void testManualClaimIsWritten() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    ClaimOutcome outcome =
        new ClaimOutcome(
            "postgres://pg.internal:5432", "MOVE", true, false, null, null, null, null, null, null);
    when(service.claimManually(
            any(OperationContext.class), any(ClaimAuthorizer.class), any(ClaimIntent.class)))
        .thenReturn(outcome);
    PlatformInstanceRegistryController controller = controller("manages", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", service);

    ResponseEntity<ClaimOutcome> response =
        controller.claimManually(new MockHttpServletRequest(), MANUAL_CLAIM);

    assertEquals(response.getStatusCode(), HttpStatus.OK);
    assertSame(response.getBody(), outcome);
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

    ResponseEntity<ClaimOutcome> response =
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

    ResponseEntity<RunResult> response =
        controller.releasePipeline(
            new MockHttpServletRequest(),
            "pipeline",
            new PipelineRelease(List.of(CLAIM_A.getUrn().toString())));

    assertEquals(response.getStatusCode(), HttpStatus.FORBIDDEN);
    verify(service, never()).releasePipeline(any(), any(), any(), any());
  }

  @Test
  public void testReleaseReturnsReleasedAndRetired() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    RunResult result =
        new RunResult(
            List.of(),
            List.of("postgres://a:5432"),
            List.of("snowflake://b"),
            List.of(),
            List.of(),
            null);
    when(service.releasePipeline(
            any(OperationContext.class), any(ClaimAuthorizer.class), eq("pipeline"), any()))
        .thenReturn(result);
    PlatformInstanceRegistryController controller = controller("manages-release", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", service);

    ResponseEntity<RunResult> response =
        controller.releasePipeline(
            new MockHttpServletRequest(),
            "pipeline",
            new PipelineRelease(List.of(CLAIM_A.getUrn().toString())));

    assertEquals(response.getStatusCode(), HttpStatus.OK);
    assertSame(response.getBody(), result);
    verify(service)
        .releasePipeline(
            any(OperationContext.class),
            any(ClaimAuthorizer.class),
            eq("pipeline"),
            eq(List.of(CLAIM_A.getUrn())));
  }

  @Test
  public void testReleasingSomethingOtherThanAConnectionIs400() {
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    PlatformInstanceRegistryController controller = controller("releases-a-dataset", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", service);

    ResponseEntity<RunResult> response =
        controller.releasePipeline(
            new MockHttpServletRequest(),
            "pipeline",
            new PipelineRelease(
                List.of("urn:li:dataset:(urn:li:dataPlatform:postgres,db.t,PROD)")));

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    verify(service, never()).releasePipeline(any(), any(), any(), any());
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
            "CREATE",
            true,
            false,
            null,
            null,
            null,
            null,
            null,
            null);
    when(service.addAlias(any(), any(), any(), any(), any())).thenReturn(outcome);
    PlatformInstanceRegistryController controller = controller("manages-alias", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", service);

    ResponseEntity<ClaimOutcome> response =
        controller.addAlias(new MockHttpServletRequest(), ALIAS);

    assertEquals(response.getStatusCode(), HttpStatus.OK);
    assertSame(response.getBody(), outcome);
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
    PlatformInstanceClaimService service = mock(PlatformInstanceClaimService.class);
    PlatformInstanceRegistryController controller = controller("aliases-a-dataset", r -> true);
    ReflectionTestUtils.setField(controller, "claimService", service);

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
    verify(service, never()).addAlias(any(), any(), any(), any(), any());
  }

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

  private static Claim claim(String platform, char key, List<String> claimedBy) {
    return Claim.builder()
        .urn(UrnUtils.getUrn("urn:li:dataPlatformConnection:" + String.valueOf(key).repeat(64)))
        .platform(platform)
        .instance("core")
        .env("PROD")
        .claimedBy(claimedBy)
        .normalizerVersion(1)
        .build();
  }

  @Test
  public void testVersionIsStableAcrossOrderAndChangesWithContent() {
    Entry a = Entry.builder().platform("snowflake").key("a").instance("prod_a").env("PROD").build();
    Entry b = Entry.builder().platform("postgres").key("b").instance(null).env("DEV").build();

    Snapshot first = PlatformInstanceSnapshots.buildSnapshot(List.of(a, b), true);
    Snapshot reordered = PlatformInstanceSnapshots.buildSnapshot(List.of(b, a), true);
    Snapshot changed =
        PlatformInstanceSnapshots.buildSnapshot(
            List.of(a, Entry.builder().platform("postgres").key("b").instance("pg").build()), true);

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
                true)
            .getVersion());
    assertNotEquals(
        first.getVersion(),
        PlatformInstanceSnapshots.buildSnapshot(List.of(a, b), false).getVersion());
  }

  @Test
  public void testSnapshotIsBuiltOncePerCacheRefreshAndFilter() {
    PlatformInstanceSnapshots snapshots = new PlatformInstanceSnapshots();
    List<Claim> claims =
        List.of(claim("snowflake", 'a', List.of()), claim("postgres", 'b', List.of()));
    List<Claim> refreshed = List.copyOf(new ArrayList<>(claims));

    Snapshot all = snapshots.snapshotFor(claims, null);

    assertSame(snapshots.snapshotFor(claims, null), all);
    assertEquals(snapshots.snapshotFor(claims, Set.of("postgres")).getEntries().size(), 1);
    assertNotSame(snapshots.snapshotFor(refreshed, null), all);
  }

  @Test
  public void testSnapshotEntriesAreHashedKeysFilteredByPlatform() {
    List<Claim> claims =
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
    Claim conflicted =
        claim("postgres", 'c', List.of("pg-core")).toBuilder()
            .conflictingPipelines(List.of("pg-adhoc"))
            .resolution(Resolution.CONFLICTED)
            .build();
    List<Claim> claims = List.of(claim("postgres", 'b', List.of("pg-core")), conflicted);

    List<Entry> entries = PlatformInstanceSnapshots.toEntries(claims, null);
    List<ClaimedConnection> adhoc =
        PlatformInstanceSnapshots.listing(claims, "pg-adhoc", null, true).getConnections();

    assertEquals(entries.stream().map(Entry::getKey).toList(), List.of("b".repeat(64)));
    // Listed apart, so a consumer can say why the connection did not resolve.
    assertEquals(
        PlatformInstanceSnapshots.toConflicted(claims, null).stream()
            .map(c -> c.getKey() + " " + c.getClaimedBy())
            .toList(),
        List.of("c".repeat(64) + " [pg-core]"));
    Snapshot without = PlatformInstanceSnapshots.buildSnapshot(entries, true);
    Snapshot with =
        PlatformInstanceSnapshots.buildSnapshot(
            entries, PlatformInstanceSnapshots.toConflicted(claims, null), true);
    assertNotEquals(with.getVersion(), without.getVersion());
    // The disagreeing pipeline still finds it, so it can leave the conflict when it stops.
    assertEquals(
        adhoc.stream().map(ClaimedConnection::getUrn).toList(),
        List.of("urn:li:dataPlatformConnection:" + "c".repeat(64)));
  }

  @Test
  public void testWithdrawnClaimIsLeftOutOfTheSnapshot() {
    // The recipe that held it dropped its platform_instance: it resolves like no claim, so it
    // must not replace or drift against a consumer's configured instance.
    Claim withdrawn =
        claim("postgres", 'w', List.of("pg-core")).toBuilder()
            .instance(null)
            .state("RETIRED")
            .resolution(Resolution.WITHDRAWN)
            .build();
    List<Claim> claims = List.of(claim("postgres", 'b', List.of("pg-core")), withdrawn);

    assertEquals(
        PlatformInstanceSnapshots.toEntries(claims, null).stream().map(Entry::getKey).toList(),
        List.of("b".repeat(64)));
    assertEquals(PlatformInstanceSnapshots.toConflicted(claims, null), List.of());
  }

  @Test
  public void testDisputedClaimThatResolvesCarriesWhoDisagrees() {
    List<PlatformInstanceRegistryCache.Conflict> others =
        List.of(new PlatformInstanceRegistryCache.Conflict("pg-adhoc", "adhoc"));
    Claim disputed =
        claim("postgres", 'd', List.of("pg-core")).toBuilder()
            .conflictingPipelines(List.of("pg-adhoc"))
            .conflicts(others)
            .resolution(Resolution.RESOLVES_DISPUTED)
            .build();
    List<Claim> claims = List.of(claim("postgres", 'b', List.of("pg-core")), disputed);

    List<Entry> entries = PlatformInstanceSnapshots.toEntries(claims, null);

    // Still served, so working lineage keeps resolving; only the disputed one says why.
    assertEquals(entries.size(), 2);
    assertEquals(entries.get(0).getConflicts(), null);
    assertEquals(entries.get(1).getConflicts(), others);
    assertNotEquals(
        PlatformInstanceSnapshots.buildSnapshot(entries, true).getVersion(),
        PlatformInstanceSnapshots.buildSnapshot(
                PlatformInstanceSnapshots.toEntries(
                    List.of(
                        claim("postgres", 'b', List.of("pg-core")),
                        claim("postgres", 'd', List.of("pg-core"))),
                    null),
                true)
            .getVersion());
  }

  @Test
  public void testDifferentConflictDetailsNeverShareAVersion() {
    ConflictedEntry joined =
        ConflictedEntry.builder()
            .platform("postgres")
            .key("k")
            .instance("a")
            .claimedBy(List.of("one,two"))
            .conflicts(List.of())
            .build();
    ConflictedEntry split =
        ConflictedEntry.builder()
            .platform("postgres")
            .key("k")
            .instance("a")
            .claimedBy(List.of("one", "two"))
            .conflicts(List.of())
            .build();

    assertNotEquals(
        PlatformInstanceSnapshots.buildSnapshot(List.of(), List.of(joined), true).getVersion(),
        PlatformInstanceSnapshots.buildSnapshot(List.of(), List.of(split), true).getVersion());
  }

  @Test
  public void testAListCountNeverRunsIntoTheNextName() {
    // "1" + "111:<name>" and "11" + "11:<name>"... spell the same text when a count has no end.
    String first = "a".repeat(11);
    List<String> eleven = new java.util.ArrayList<>(List.of(first));
    StringBuilder rest = new StringBuilder();
    for (int i = 0; i < 10; i++) {
      eleven.add("b".repeat(8));
      rest.append("8:").append("b".repeat(8));
    }
    String one = first + rest;
    assertEquals(one.length(), 111);
    ConflictedEntry single =
        ConflictedEntry.builder()
            .platform("postgres")
            .key("k")
            .instance("a")
            .claimedBy(List.of(one))
            .conflicts(List.of())
            .build();
    ConflictedEntry many =
        ConflictedEntry.builder()
            .platform("postgres")
            .key("k")
            .instance("a")
            .claimedBy(eleven)
            .conflicts(List.of())
            .build();
    assertNotEquals(
        PlatformInstanceSnapshots.buildSnapshot(List.of(), List.of(single), true).getVersion(),
        PlatformInstanceSnapshots.buildSnapshot(List.of(), List.of(many), true).getVersion());
  }

  @Test
  public void testClaimedByListsOnlyThatPipelinesConnections() {
    List<Claim> claims =
        List.of(
            claim("mysql", 'a', List.of("mysql-core", "mysql-replica")),
            claim("mysql", 'b', List.of("mysql-replica")),
            claim("postgres", 'c', List.of("mysql-core")));

    List<ClaimedConnection> all =
        PlatformInstanceSnapshots.listing(claims, "mysql-core", null, true).getConnections();
    List<ClaimedConnection> mysqlOnly =
        PlatformInstanceSnapshots.listing(claims, "mysql-core", Set.of("mysql"), true)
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
    return controller(actor, allowed, checked, Set.of(), CLAIM_A, CLAIM_B);
  }

  /** As above, with the caller's policies and the registry's claims. */
  private static PlatformInstanceRegistryController controller(
      String actor,
      Predicate<String> allowed,
      List<String> checked,
      Set<DataHubPolicyInfo> policies,
      Claim... claims) {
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
