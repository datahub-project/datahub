package io.datahubproject.metadata.context;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authorization.SessionActorIdentity;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.exception.ActorAccessException;
import io.datahubproject.metadata.services.RestrictedService;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class OperationContextTest {
  private SystemTelemetryContext mockSystemTelemetryContext;
  private SystemMetadata mockSystemMetadata;
  private ObjectMapper mockObjectMapper;

  @BeforeMethod
  public void setUp() {
    mockSystemTelemetryContext = mock(SystemTelemetryContext.class);
    mockSystemMetadata = mock(SystemMetadata.class);
    mockObjectMapper = mock(ObjectMapper.class);
  }

  /** Only a system context can let its writes remove stored references to retired types. */
  @Test
  public void testRetiredReferenceRemovalIsSystemOnlyAndSessionsDoNotInheritIt() {
    final OperationContext system = TestOperationContexts.systemContextNoSearchAuthorization();
    assertFalse(system.removesRetiredReferences());

    final OperationContext cleanup = system.withRetiredReferenceRemoval();
    assertTrue(cleanup.removesRetiredReferences());
    assertTrue(cleanup.isSystemAuth());
    assertFalse(system.removesRetiredReferences(), "the context it was made from is unchanged");
    assertNotEquals(
        cleanup.getValidationContext().getCacheKeyComponent(),
        system.getValidationContext().getCacheKeyComponent(),
        "a context that removes retired references doesn't share cached results with one that doesn't");

    // A request's session made from it never carries the flag, whoever authenticated.
    final OperationContext userSession =
        cleanup.asSession(
            RequestContext.TEST, Authorizer.EMPTY, TestOperationContexts.TEST_USER_AUTH);
    assertFalse(userSession.removesRetiredReferences());
    assertFalse(userSession.getValidationContext().isRemovesRetiredReferences());
    final OperationContext systemSession =
        cleanup.asSession(
            RequestContext.TEST, Authorizer.EMPTY, cleanup.getSessionAuthentication());
    assertTrue(systemSession.isSystemAuth());
    assertFalse(systemSession.removesRetiredReferences());
    assertFalse(systemSession.getValidationContext().isRemovesRetiredReferences());
  }

  @Test
  public void testRetiredReferenceRemovalNeedsSystemAuthentication() {
    final OperationContext userSession =
        TestOperationContexts.userContextNoSearchAuthorization(
            UrnUtils.getUrn("urn:li:corpuser:mallory"));
    org.testng.Assert.expectThrows(
        IllegalStateException.class, userSession::withRetiredReferenceRemoval);

    // Set on a user session by other means, the flag is not honoured.
    final OperationContext flagged =
        userSession.toBuilder()
            .validationContext(ValidationContext.builder().removesRetiredReferences(true).build())
            .build(userSession.getSessionActorContext(), false);
    assertTrue(flagged.getValidationContext().isRemovesRetiredReferences());
    assertFalse(flagged.removesRetiredReferences());
  }

  @Test
  public void testSystemPrivilegeEscalation() {
    Authentication systemAuth = new Authentication(new Actor(ActorType.USER, "SYSTEM"), "");
    Authentication userAuth = new Authentication(new Actor(ActorType.USER, "USER"), "");

    // Allows system authentication
    OperationContext systemOpContext =
        OperationContext.asSystem(
            OperationContextConfig.builder().build(),
            systemAuth,
            mock(EntityRegistry.class),
            mock(ServicesRegistryContext.class),
            null,
            TestOperationContexts.emptyActiveUsersRetrieverContext(null),
            mock(ValidationContext.class),
            null,
            true);

    OperationContext opContext =
        systemOpContext.asSession(RequestContext.TEST, Authorizer.EMPTY, userAuth);

    assertEquals(
        opContext.getAuthentication(), systemAuth, "Expected system authentication when allowed");
    assertEquals(
        opContext.getAuditStamp().getActor().getId(),
        "USER",
        "Audit stamp expected to match the user's identity");
    assertEquals(opContext.getSessionAuthentication(), userAuth);
    assertEquals(opContext.getSessionActorContext().getAuthentication(), userAuth);
    assertEquals(opContext.getActorContext().getAuthentication(), systemAuth);
    assertEquals(opContext.getSystemActorContext().getAuthentication(), systemAuth);
    assertEquals(opContext.getSystemAuthentication().get(), systemAuth);

    // Do not allow system auth
    OperationContext opContextNoSystem =
        systemOpContext.toBuilder()
            .operationContextConfig(
                systemOpContext.getOperationContextConfig().toBuilder()
                    .allowSystemAuthentication(false)
                    .build())
            .build(userAuth, true);

    assertEquals(
        opContextNoSystem.getAuthentication(),
        userAuth,
        "Expect user authentication when system authentication is not allowed");
    assertEquals(
        opContextNoSystem.getAuditStamp().getActor().getId(),
        "USER",
        "Audit stamp expected to match the user's identity");
    assertEquals(opContextNoSystem.getSessionActorContext().getAuthentication(), userAuth);
    assertEquals(opContextNoSystem.getActorContext().getAuthentication(), userAuth);
    assertEquals(opContextNoSystem.getSystemActorContext().getAuthentication(), systemAuth);
    assertEquals(opContextNoSystem.getSystemAuthentication().get(), systemAuth);
    assertEquals(opContextNoSystem.getSystemActorContext().getAuthentication(), systemAuth);
    assertEquals(opContextNoSystem.getSessionAuthentication(), userAuth);
  }

  @Test
  public void testWithTraceId_WithTraceContextAndSystemMetadata() {
    when(mockSystemTelemetryContext.withTraceId(eq(mockSystemMetadata), anyBoolean()))
        .thenReturn(mockSystemMetadata);

    SystemMetadata result = buildTraceMock().withTraceId(mockSystemMetadata);

    verify(mockSystemTelemetryContext).withTraceId(mockSystemMetadata, false);
    assertEquals(result, mockSystemMetadata);
  }

  @Test
  public void testWithTraceId_NullSystemMetadata() {
    SystemMetadata result = buildTraceMock().withTraceId(null);

    verifyNoInteractions(mockSystemTelemetryContext);
    assertNull(result);
  }

  @Test
  public void testWithTraceId_NullTraceContext() {
    OperationContext operationContext = buildTraceMock(() -> null);

    SystemMetadata result = operationContext.withTraceId(mockSystemMetadata);

    assertEquals(result, mockSystemMetadata);
  }

  @Test
  public void testWithSpan_WithTraceContext() {
    String spanName = "testSpan";
    String[] attributes = {"attr1", "attr2"};
    final boolean[] operationExecuted = {false};
    Supplier<String> operation =
        () -> {
          operationExecuted[0] = true;
          return "result";
        };

    // Capture the supplier passed to withSpan to verify it's executed
    doAnswer(
            invocation -> {
              Supplier<?> capturedSupplier = invocation.getArgument(1);
              return capturedSupplier.get();
            })
        .when(mockSystemTelemetryContext)
        .withSpan(eq(spanName), any(Supplier.class), eq(attributes));

    String result = buildTraceMock().withSpan(spanName, operation, attributes);

    verify(mockSystemTelemetryContext).withSpan(eq(spanName), any(Supplier.class), eq(attributes));
    assertTrue(operationExecuted[0], "The operation supplier should have been executed");
    assertEquals(result, "result", "The result should match the operation's return value");
  }

  @Test
  public void testWithSpan_NullTraceContext() {
    OperationContext operationContext = buildTraceMock(() -> null);

    String spanName = "testSpan";
    String[] attributes = {"attr1", "attr2"};
    Supplier<String> operation = () -> "result";

    String result = operationContext.withSpan(spanName, operation, attributes);

    assertEquals(result, "result");
  }

  @Test
  public void testWithSpan_RunnableWithTraceContext() {
    String spanName = "testSpan";
    String[] attributes = {"attr1", "attr2"};
    Runnable operation = mock(Runnable.class);

    buildTraceMock().withSpan(spanName, operation, attributes);

    verify(mockSystemTelemetryContext).withSpan(eq(spanName), eq(operation), eq(attributes));
    verifyNoMoreInteractions(operation);
  }

  @Test
  public void testWithQueueSpan_SingleSystemMetadata() {
    String spanName = "testQueueSpan";
    String topicName = "testTopic";
    String[] attributes = {"attr1", "attr2"};
    Runnable operation = mock(Runnable.class);

    buildTraceMock().withQueueSpan(spanName, mockSystemMetadata, topicName, operation, attributes);

    verify(mockSystemTelemetryContext)
        .withQueueSpan(
            eq(spanName),
            eq(List.of(mockSystemMetadata)),
            eq(topicName),
            eq(operation),
            eq(attributes));
  }

  @Test
  public void testWithQueueSpan_MultipleSystemMetadata() {
    String spanName = "testQueueSpan";
    String topicName = "testTopic";
    String[] attributes = {"attr1", "attr2"};
    Runnable operation = mock(Runnable.class);
    List<SystemMetadata> systemMetadataList = Arrays.asList(mockSystemMetadata, mockSystemMetadata);

    buildTraceMock().withQueueSpan(spanName, systemMetadataList, topicName, operation, attributes);

    verify(mockSystemTelemetryContext)
        .withQueueSpan(
            eq(spanName), eq(systemMetadataList), eq(topicName), eq(operation), eq(attributes));
  }

  @Test
  public void testTraceException() throws Exception {
    Set<Throwable> throwables = new HashSet<>();
    throwables.add(new RuntimeException("test exception 1"));
    throwables.add(new IllegalArgumentException("test exception 2"));

    String expectedJson = "[{\"message\":\"test exception 1\"},{\"message\":\"test exception 2\"}]";
    when(mockObjectMapper.writeValueAsString(any())).thenReturn(expectedJson);

    String result = buildTraceMock().traceException(throwables);

    verify(mockObjectMapper).writeValueAsString(any());
    assertEquals(result, expectedJson);
  }

  @Test
  public void testTraceException_JsonProcessingError() throws Exception {
    Set<Throwable> throwables = new HashSet<>();
    RuntimeException ex1 = new RuntimeException("test exception 1");
    IllegalArgumentException ex2 = new IllegalArgumentException("test exception 2");
    throwables.add(ex1);
    throwables.add(ex2);

    when(mockObjectMapper.writeValueAsString(any()))
        .thenThrow(new com.fasterxml.jackson.core.JsonProcessingException("") {});

    String result = buildTraceMock().traceException(throwables);

    verify(mockObjectMapper).writeValueAsString(any());
    assertTrue(result.contains("test exception 1"));
    assertTrue(result.contains("test exception 2"));
  }

  @Test
  public void testGetEntityAspectNames_ByEntityType() {
    // Arrange
    String entityType = "dataset";
    Set<String> expectedAspectNames =
        new HashSet<>(Arrays.asList("ownership", "status", "description"));

    EntityRegistryContext mockEntityRegistryContext = mock(EntityRegistryContext.class);
    when(mockEntityRegistryContext.getEntityAspectNames(eq(entityType)))
        .thenReturn(expectedAspectNames);

    // Mock RetrieverContext and dependencies
    CachingAspectRetriever mockAspectRetriever = mock(CachingAspectRetriever.class);
    RetrieverContext mockRetrieverContext = mock(RetrieverContext.class);
    when(mockRetrieverContext.getAspectRetriever()).thenReturn(mockAspectRetriever);
    when(mockRetrieverContext.getCachingAspectRetriever()).thenReturn(mockAspectRetriever);

    // Mock Authorizer
    Authorizer mockAuthorizer = mock(Authorizer.class);

    // Mock Actor and Authentication
    Actor actor = new Actor(ActorType.USER, "USER");
    Authentication authentication = new Authentication(actor, "");

    // Setup Actor URN and mock Authorizer responses
    Urn actorUrn = UrnUtils.getUrn(actor.toUrnStr());
    SessionActorIdentity identity = SessionActorIdentity.empty(actorUrn);
    when(mockAuthorizer.resolveSessionActorIdentity(eq(actorUrn)))
        .thenReturn(Optional.of(identity));
    when(mockAuthorizer.getActorPolicies(
            eq(actorUrn), eq(identity.getGroups()), eq(identity.getDirectRoles())))
        .thenReturn(Collections.emptySet());

    // Mock ActorContext isActive
    ActorContext mockActorContext = mock(ActorContext.class);
    when(mockActorContext.isActive(any(OperationContext.class), any(AspectRetriever.class)))
        .thenReturn(true);

    // Build OperationContext with all required dependencies
    OperationContext operationContext =
        OperationContext.builder()
            .operationContextConfig(OperationContextConfig.builder().build())
            .entityRegistryContext(mockEntityRegistryContext)
            .retrieverContext(mockRetrieverContext)
            .authorizationContext(AuthorizationContext.builder().authorizer(mockAuthorizer).build())
            .searchContext(SearchContext.EMPTY)
            .objectMapperContext(ObjectMapperContext.DEFAULT)
            .validationContext(mock(ValidationContext.class))
            .build(authentication, false);

    // Act
    Set<String> actualAspectNames = operationContext.getEntityAspectNames(entityType);

    // Assert
    assertEquals(actualAspectNames, expectedAspectNames);
    verify(mockEntityRegistryContext).getEntityAspectNames(entityType);
  }

  @Test
  public void testSessionBuildResolvesActorIdentityOnce() {
    Authentication userAuth = new Authentication(new Actor(ActorType.USER, "USER"), "");
    Urn actorUrn = UrnUtils.getUrn(userAuth.getActor().toUrnStr());
    Urn groupUrn = UrnUtils.getUrn("urn:li:corpGroup:test");
    SessionActorIdentity identity = new SessionActorIdentity(actorUrn, List.of(groupUrn), Set.of());

    Authorizer mockAuthorizer = mock(Authorizer.class);
    when(mockAuthorizer.resolveSessionActorIdentity(actorUrn)).thenReturn(Optional.of(identity));
    when(mockAuthorizer.getActorPolicies(
            eq(actorUrn), eq(identity.getGroups()), eq(identity.getDirectRoles())))
        .thenReturn(Collections.emptySet());

    OperationContext systemOpContext =
        OperationContext.asSystem(
            OperationContextConfig.builder().build(),
            new Authentication(new Actor(ActorType.USER, "SYSTEM"), ""),
            mock(EntityRegistry.class),
            mock(ServicesRegistryContext.class),
            null,
            TestOperationContexts.emptyActiveUsersRetrieverContext(null),
            mock(ValidationContext.class),
            null,
            false);

    systemOpContext.asSession(RequestContext.TEST, mockAuthorizer, userAuth);

    verify(mockAuthorizer).resolveSessionActorIdentity(actorUrn);
    verify(mockAuthorizer)
        .getActorPolicies(actorUrn, identity.getGroups(), identity.getDirectRoles());
    verifyNoMoreInteractions(mockAuthorizer);
  }

  @Test
  public void testSkipCacheStillCachesIdentityForLazyRoleResolution() {
    Authentication userAuth = new Authentication(new Actor(ActorType.USER, "USER"), "");
    Urn actorUrn = UrnUtils.getUrn(userAuth.getActor().toUrnStr());
    Urn groupUrn = UrnUtils.getUrn("urn:li:corpGroup:test");
    Urn inheritedRole = UrnUtils.getUrn("urn:li:dataHubRole:Admin");
    SessionActorIdentity identity = new SessionActorIdentity(actorUrn, List.of(groupUrn), Set.of());

    Authorizer mockAuthorizer = mock(Authorizer.class);
    when(mockAuthorizer.resolveSessionActorIdentity(actorUrn)).thenReturn(Optional.of(identity));
    when(mockAuthorizer.getActorPolicies(
            eq(actorUrn), eq(identity.getGroups()), eq(identity.getDirectRoles())))
        .thenReturn(Collections.emptySet());

    ActorGroupMembershipService membershipService = mock(ActorGroupMembershipService.class);
    when(membershipService.fetchRolesViaGroups(any(OperationContext.class), eq(List.of(groupUrn))))
        .thenReturn(Set.of(inheritedRole));

    OperationContext systemOpContext =
        OperationContext.asSystem(
            OperationContextConfig.builder().build(),
            new Authentication(new Actor(ActorType.USER, "SYSTEM"), ""),
            mock(EntityRegistry.class),
            ServicesRegistryContext.builder()
                .restrictedService(mock(RestrictedService.class))
                .actorGroupMembershipService(membershipService)
                .build(),
            null,
            TestOperationContexts.emptyActiveUsersRetrieverContext(null),
            mock(ValidationContext.class),
            null,
            false);

    OperationContext sessionContext;
    try {
      sessionContext =
          OperationContext.asSession(
              systemOpContext, RequestContext.TEST, mockAuthorizer, userAuth, true, true);
    } catch (ActorAccessException e) {
      throw new RuntimeException(e);
    }

    assertEquals(sessionContext.getSessionActorContext().getGroupMembership(), List.of(groupUrn));
    assertEquals(
        sessionContext
            .getAuthorizationContext()
            .resolveSessionActorRoles(sessionContext, sessionContext.getSessionActorContext()),
        Set.of(inheritedRole));
    verify(membershipService, times(1))
        .fetchRolesViaGroups(any(OperationContext.class), eq(List.of(groupUrn)));
  }

  @Test
  public void withReadPreference_updatesPrimaryStorageContext() {
    OperationContext opContext = TestOperationContexts.systemContextNoValidate();
    OperationContext readContext = opContext.withReadPreference(ReadPreference.READ);

    assertEquals(readContext.getPrimaryStorageContext().getReadPreference(), ReadPreference.READ);
    assertEquals(opContext.getPrimaryStorageContext().getReadPreference(), ReadPreference.PRIMARY);
  }

  @Test
  public void asSystem_usesProvidedPrimaryStorageContext() {
    PrimaryStorageContext storageContext =
        PrimaryStorageContext.builder()
            .readPreference(ReadPreference.READ)
            .includeReadPreferenceInEntityCacheKey(true)
            .build();
    OperationContext opContext =
        OperationContext.asSystem(
            OperationContextConfig.builder().build(),
            new Authentication(new Actor(ActorType.USER, "SYSTEM"), ""),
            mock(EntityRegistry.class),
            null,
            null,
            TestOperationContexts.emptyActiveUsersRetrieverContext(null),
            mock(ValidationContext.class),
            null,
            storageContext,
            false);

    assertEquals(opContext.getPrimaryStorageContext(), storageContext);
  }

  @Test
  public void testEntityRegistryContextHashCodeIsStableAndConsistentWithEquals() {
    EntityRegistry entityRegistry = TestOperationContexts.defaultEntityRegistry();
    EntityRegistryContext context = EntityRegistryContext.builder().build(entityRegistry);

    assertEquals(context.hashCode(), context.hashCode());

    EntityRegistryContext otherContext = EntityRegistryContext.builder().build(entityRegistry);
    assertEquals(context, otherContext);
    assertEquals(context.hashCode(), otherContext.hashCode());
  }

  private OperationContext buildTraceMock() {
    return buildTraceMock(null);
  }

  private OperationContext buildTraceMock(Supplier<SystemTelemetryContext> traceContextSupplier) {
    return TestOperationContexts.systemContextTraceNoSearchAuthorization(
        () -> ObjectMapperContext.builder().objectMapper(mockObjectMapper).build(),
        traceContextSupplier == null ? () -> mockSystemTelemetryContext : traceContextSupplier);
  }
}
