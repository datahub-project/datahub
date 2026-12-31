package com.linkedin.metadata.resources.entity;

import static com.linkedin.metadata.Constants.CORP_USER_CREDENTIALS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.CORP_USER_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATASET_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.INVITE_TOKEN_ASPECT_NAME;
import static com.linkedin.metadata.Constants.QUERY_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.QUERY_SUBJECTS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SECRET_VALUE_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VIEW_PROPERTIES_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataMap;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.run.AspectRowSummary;
import com.linkedin.metadata.run.AspectRowSummaryArray;
import com.linkedin.metadata.run.IngestionRunSummary;
import com.linkedin.metadata.run.IngestionRunSummaryArray;
import com.linkedin.metadata.systemmetadata.SystemMetadataService;
import com.linkedin.parseq.Engine;
import com.linkedin.parseq.EngineBuilder;
import com.linkedin.parseq.Task;
import com.linkedin.query.QuerySubject;
import com.linkedin.query.QuerySubjectArray;
import com.linkedin.query.QuerySubjects;
import com.linkedin.restli.common.HttpStatus;
import com.linkedin.restli.server.RestLiServiceException;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** Per-row authorization for {@code runs?action=describe} and READ check for {@code list}. */
public class BatchIngestionRunResourceDescribeTest {
  private static final String RUN_ID = "my-run-id";
  private static final String MANAGE_SECRETS_PRIVILEGE = "MANAGE_SECRETS";
  private static final Urn DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,describe_table,PROD)");
  private static final Urn SECRET = UrnUtils.getUrn("urn:li:dataHubSecret:db-password");
  private static final Urn INVITE_TOKEN = UrnUtils.getUrn("urn:li:inviteToken:admin-invite");
  private static final Urn USER = UrnUtils.getUrn("urn:li:corpuser:alice");
  private static final Urn QUERY = UrnUtils.getUrn("urn:li:query:select-sensitive");

  /** Controls {@link AuthUtil#isRestApiAuthorizationEnabled()} via its protected initializer. */
  private static class RestApiAuthorization extends AuthUtil {
    void configure(boolean enabled) {
      restApiAuthorizationEnabled = enabled;
      init();
    }
  }

  private final RestApiAuthorization restApiAuthorization = new RestApiAuthorization();
  private boolean previousRestApiAuth;

  private BatchIngestionRunResource resource;
  private SystemMetadataService systemMetadataService;
  private EntityService<?> entityService;
  private AspectRetriever aspectRetriever;
  private Authorizer authorizer;
  private Engine parseqEngine;

  @BeforeMethod
  public void setup() throws Exception {
    previousRestApiAuth = AuthUtil.isRestApiAuthorizationEnabled();
    restApiAuthorization.configure(true);

    systemMetadataService = mock(SystemMetadataService.class);
    entityService = mock(EntityService.class);
    aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry())
        .thenReturn(TestOperationContexts.defaultEntityRegistry());
    authorizer = mock(Authorizer.class);
    grantPrivileges(Set.of(PoliciesConfig.VIEW_ENTITY_PAGE_PRIVILEGE.getType()));

    resource = new BatchIngestionRunResource();
    inject("systemMetadataService", systemMetadataService);
    inject("entityService", entityService);
    inject("authorizer", authorizer);
    inject(
        "systemOperationContext",
        TestOperationContexts.systemContextNoSearchAuthorization(aspectRetriever));

    final Authentication authentication = mock(Authentication.class);
    when(authentication.getActor()).thenReturn(new Actor(ActorType.USER, "user"));
    AuthenticationContext.setAuthentication(authentication);

    parseqEngine =
        new EngineBuilder()
            .setTaskExecutor(Runnable::run)
            .setTimerScheduler(Executors.newSingleThreadScheduledExecutor())
            .build();
  }

  @AfterMethod
  public void tearDown() {
    restApiAuthorization.configure(previousRestApiAuth);
    AuthenticationContext.remove();
    parseqEngine.shutdown();
  }

  @Test
  public void describeDropsPrivilegedAndSensitiveRowsForDefaultViewCaller() throws Exception {
    when(systemMetadataService.findByRunId(
            any(OperationContext.class), eq(RUN_ID), eq(false), eq(0), eq(10)))
        .thenAnswer(
            invocation ->
                List.of(
                    row(SECRET, SECRET_VALUE_ASPECT_NAME),
                    row(INVITE_TOKEN, INVITE_TOKEN_ASPECT_NAME),
                    row(USER, CORP_USER_CREDENTIALS_ASPECT_NAME),
                    row(DATASET, DATASET_PROPERTIES_ASPECT_NAME),
                    row(USER, CORP_USER_INFO_ASPECT_NAME)));
    when(entityService.getLatestEnvelopedAspect(
            any(OperationContext.class), anyString(), any(Urn.class), anyString()))
        .thenReturn(new EnvelopedAspect().setValue(new Aspect(new DataMap())));

    final AspectRowSummaryArray withAspect =
        awaitTask(resource.describe(RUN_ID, 0, 10, false, true));
    assertEquals(
        withAspect.stream()
            .map(summary -> summary.getUrn() + "|" + summary.getAspectName())
            .collect(Collectors.toSet()),
        Set.of(
            DATASET + "|" + DATASET_PROPERTIES_ASPECT_NAME,
            USER + "|" + CORP_USER_INFO_ASPECT_NAME));
    assertTrue(withAspect.stream().allMatch(AspectRowSummary::hasAspect));
    verify(entityService, never())
        .getLatestEnvelopedAspect(any(OperationContext.class), anyString(), eq(SECRET), anyString());
    verify(entityService, never())
        .getLatestEnvelopedAspect(
            any(OperationContext.class), anyString(), eq(INVITE_TOKEN), anyString());
    verify(entityService, never())
        .getLatestEnvelopedAspect(
            any(OperationContext.class),
            anyString(),
            eq(USER),
            eq(CORP_USER_CREDENTIALS_ASPECT_NAME));

    final AspectRowSummaryArray withoutAspect =
        awaitTask(resource.describe(RUN_ID, 0, 10, false, false));
    assertEquals(
        withoutAspect.stream()
            .map(summary -> summary.getUrn() + "|" + summary.getAspectName())
            .collect(Collectors.toSet()),
        Set.of(
            DATASET + "|" + DATASET_PROPERTIES_ASPECT_NAME,
            USER + "|" + CORP_USER_INFO_ASPECT_NAME));
    assertTrue(withoutAspect.stream().noneMatch(AspectRowSummary::hasAspect));
  }

  @Test
  public void describeReturnsAllRowsForAuthorizedCaller() throws Exception {
    grantPrivileges(
        Set.of(
            PoliciesConfig.VIEW_ENTITY_PAGE_PRIVILEGE.getType(),
            MANAGE_SECRETS_PRIVILEGE,
            PoliciesConfig.MANAGE_USER_CREDENTIALS_PRIVILEGE.getType(),
            PoliciesConfig.VIEW_ENTITY_QUERIES_PRIVILEGE.getType()));
    when(aspectRetriever.getLatestAspectObjects(
            any(), eq(Set.of(QUERY)), eq(Set.of(QUERY_SUBJECTS_ASPECT_NAME))))
        .thenReturn(Map.of(QUERY, Map.of(QUERY_SUBJECTS_ASPECT_NAME, querySubjects(DATASET))));

    final List<AspectRowSummary> allRows =
        List.of(
            row(SECRET, SECRET_VALUE_ASPECT_NAME),
            row(INVITE_TOKEN, INVITE_TOKEN_ASPECT_NAME),
            row(USER, CORP_USER_CREDENTIALS_ASPECT_NAME),
            row(QUERY, QUERY_PROPERTIES_ASPECT_NAME),
            row(DATASET, VIEW_PROPERTIES_ASPECT_NAME),
            row(DATASET, DATASET_PROPERTIES_ASPECT_NAME));
    when(systemMetadataService.findByRunId(
            any(OperationContext.class), eq(RUN_ID), eq(false), eq(0), eq(10)))
        .thenReturn(allRows);
    when(entityService.getLatestEnvelopedAspect(
            any(OperationContext.class), anyString(), any(Urn.class), anyString()))
        .thenReturn(new EnvelopedAspect().setValue(new Aspect(new DataMap())));

    final AspectRowSummaryArray rows = awaitTask(resource.describe(RUN_ID, 0, 10, false, true));
    assertEquals(rows.size(), allRows.size());
    assertTrue(rows.stream().allMatch(AspectRowSummary::hasAspect));
  }

  @Test
  public void describeEnforcesQuerySqlAuthorization() throws Exception {
    when(aspectRetriever.getLatestAspectObjects(
            any(), eq(Set.of(QUERY)), eq(Set.of(QUERY_SUBJECTS_ASPECT_NAME))))
        .thenReturn(Map.of(QUERY, Map.of(QUERY_SUBJECTS_ASPECT_NAME, querySubjects(DATASET))));
    when(systemMetadataService.findByRunId(
            any(OperationContext.class), eq(RUN_ID), eq(false), eq(0), eq(10)))
        .thenAnswer(
            invocation ->
                List.of(
                    row(QUERY, QUERY_PROPERTIES_ASPECT_NAME),
                    row(DATASET, VIEW_PROPERTIES_ASPECT_NAME),
                    row(DATASET, DATASET_PROPERTIES_ASPECT_NAME)));
    when(entityService.getLatestEnvelopedAspect(
            any(OperationContext.class), anyString(), any(Urn.class), anyString()))
        .thenReturn(new EnvelopedAspect().setValue(new Aspect(new DataMap())));

    final AspectRowSummaryArray denied = awaitTask(resource.describe(RUN_ID, 0, 10, false, true));
    assertEquals(denied.size(), 1);
    assertEquals(denied.get(0).getAspectName(), DATASET_PROPERTIES_ASPECT_NAME);
    assertTrue(denied.get(0).hasAspect());

    grantPrivileges(
        Set.of(
            PoliciesConfig.VIEW_ENTITY_PAGE_PRIVILEGE.getType(),
            PoliciesConfig.VIEW_ENTITY_QUERIES_PRIVILEGE.getType()));

    final AspectRowSummaryArray allowed = awaitTask(resource.describe(RUN_ID, 0, 10, false, true));
    assertEquals(allowed.size(), 3);
    assertTrue(allowed.stream().allMatch(AspectRowSummary::hasAspect));
  }

  @Test
  public void describeDropsSensitiveAspectsEvenWhenRestApiAuthDisabled() throws Exception {
    restApiAuthorization.configure(false);
    when(systemMetadataService.findByRunId(
            any(OperationContext.class), eq(RUN_ID), eq(false), eq(0), eq(10)))
        .thenReturn(
            List.of(
                row(USER, CORP_USER_CREDENTIALS_ASPECT_NAME),
                row(USER, CORP_USER_INFO_ASPECT_NAME)));
    when(entityService.getLatestEnvelopedAspect(
            any(OperationContext.class), anyString(), any(Urn.class), anyString()))
        .thenReturn(new EnvelopedAspect().setValue(new Aspect(new DataMap())));

    final AspectRowSummaryArray rows = awaitTask(resource.describe(RUN_ID, 0, 10, false, true));
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0).getUrn(), USER.toString());
    assertEquals(rows.get(0).getAspectName(), CORP_USER_INFO_ASPECT_NAME);
    assertTrue(rows.get(0).hasAspect());
  }

  @Test
  public void describeFailsClosedOnAuthorizerOrUrnErrors() throws Exception {
    final Urn throwingEntity =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,boom_table,PROD)");
    when(authorizer.authorize(any(AuthorizationRequest.class)))
        .thenAnswer(
            invocation -> {
              final AuthorizationRequest request = invocation.getArgument(0);
              if (request.getResourceSpec().isPresent()
                  && throwingEntity.toString().equals(request.getResourceSpec().get().getEntity())) {
                throw new RuntimeException("authorizer boom");
              }
              if (PoliciesConfig.VIEW_ALL_QUERIES_PRIVILEGE
                  .getType()
                  .equals(request.getPrivilege())) {
                throw new RuntimeException("batch query auth boom");
              }
              final boolean allowed =
                  PoliciesConfig.VIEW_ENTITY_PAGE_PRIVILEGE
                      .getType()
                      .equals(request.getPrivilege());
              return new AuthorizationResult(
                  request,
                  allowed ? AuthorizationResult.Type.ALLOW : AuthorizationResult.Type.DENY,
                  "");
            });

    final AspectRowSummary malformed =
        new AspectRowSummary()
            .setRunId(RUN_ID)
            .setUrn("not-a-valid-urn")
            .setAspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .setTimestamp(0L)
            .setMetadata("{}")
            .setVersion(0L)
            .setKeyAspect(false);

    when(systemMetadataService.findByRunId(
            any(OperationContext.class), eq(RUN_ID), eq(false), eq(0), eq(10)))
        .thenReturn(
            List.of(
                row(throwingEntity, DATASET_PROPERTIES_ASPECT_NAME),
                row(QUERY, QUERY_PROPERTIES_ASPECT_NAME),
                malformed,
                row(DATASET, DATASET_PROPERTIES_ASPECT_NAME)));
    when(entityService.getLatestEnvelopedAspect(
            any(OperationContext.class), anyString(), any(Urn.class), anyString()))
        .thenReturn(new EnvelopedAspect().setValue(new Aspect(new DataMap())));

    final AspectRowSummaryArray rows = awaitTask(resource.describe(RUN_ID, 0, 10, false, true));
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0).getUrn(), DATASET.toString());
    assertTrue(rows.get(0).hasAspect());
    verify(entityService, never())
        .getLatestEnvelopedAspect(
            any(OperationContext.class), anyString(), eq(throwingEntity), anyString());
    verify(entityService, never())
        .getLatestEnvelopedAspect(any(OperationContext.class), anyString(), eq(QUERY), anyString());
  }

  @Test
  public void listRequiresEntityReadPrivilege() throws Exception {
    grantPrivileges(Set.of());
    final RestLiServiceException denied =
        expectThrows(RestLiServiceException.class, () -> resource.list(0, 10, false));
    assertEquals(denied.getStatus(), HttpStatus.S_403_FORBIDDEN);
    verify(systemMetadataService, never())
        .listRuns(any(OperationContext.class), anyInt(), anyInt(), anyBoolean());

    grantPrivileges(Set.of(PoliciesConfig.VIEW_ENTITY_PAGE_PRIVILEGE.getType()));
    when(systemMetadataService.listRuns(any(OperationContext.class), eq(0), eq(10), eq(false)))
        .thenReturn(List.of(new IngestionRunSummary().setRunId(RUN_ID)));

    final IngestionRunSummaryArray runs = awaitTask(resource.list(0, 10, false));
    assertEquals(runs.size(), 1);
    assertEquals(runs.get(0).getRunId(), RUN_ID);
    assertFalse(runs.isEmpty());
  }

  @Test
  public void describeHandlesEmptyPageAndIncludeSoft() throws Exception {
    when(systemMetadataService.findByRunId(any(OperationContext.class), eq(RUN_ID), eq(false), eq(0), eq(10)))
        .thenReturn(List.of());
    final AspectRowSummaryArray empty = awaitTask(resource.describe(RUN_ID, 0, 10, false, true));
    assertTrue(empty.isEmpty());

    when(systemMetadataService.findByRunId(any(OperationContext.class), eq(RUN_ID), eq(true), eq(0), eq(10)))
        .thenReturn(List.of(row(DATASET, DATASET_PROPERTIES_ASPECT_NAME), row(SECRET, SECRET_VALUE_ASPECT_NAME)));
    final AspectRowSummaryArray softRows = awaitTask(resource.describe(RUN_ID, 0, 10, true, false));
    assertEquals(softRows.size(), 1);
    assertEquals(softRows.get(0).getUrn(), DATASET.toString());
  }

  @Test
  public void describeFallsBackPerUrnWhenSameTypeBatchIsMixed() throws Exception {
    final Urn deniedDataset =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,denied_table,PROD)");
    when(authorizer.authorize(any(AuthorizationRequest.class)))
        .thenAnswer(
            invocation -> {
              final AuthorizationRequest request = invocation.getArgument(0);
              final boolean isDeniedDataset =
                  request.getResourceSpec().isPresent()
                      && deniedDataset.toString().equals(request.getResourceSpec().get().getEntity());
              final boolean allowed =
                  !isDeniedDataset
                      && PoliciesConfig.VIEW_ENTITY_PAGE_PRIVILEGE
                          .getType()
                          .equals(request.getPrivilege());
              return new AuthorizationResult(
                  request,
                  allowed ? AuthorizationResult.Type.ALLOW : AuthorizationResult.Type.DENY,
                  "");
            });
    when(systemMetadataService.findByRunId(any(OperationContext.class), eq(RUN_ID), eq(false), eq(0), eq(10)))
        .thenReturn(
            List.of(
                row(DATASET, DATASET_PROPERTIES_ASPECT_NAME),
                row(deniedDataset, DATASET_PROPERTIES_ASPECT_NAME)));

    final AspectRowSummaryArray rows = awaitTask(resource.describe(RUN_ID, 0, 10, false, false));
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0).getUrn(), DATASET.toString());
  }

  private void grantPrivileges(final Set<String> allowedPrivileges) {
    when(authorizer.authorize(any(AuthorizationRequest.class)))
        .thenAnswer(
            invocation -> {
              final AuthorizationRequest request = invocation.getArgument(0);
              final boolean allowed = allowedPrivileges.contains(request.getPrivilege());
              return new AuthorizationResult(
                  request,
                  allowed ? AuthorizationResult.Type.ALLOW : AuthorizationResult.Type.DENY,
                  "");
            });
  }

  private static AspectRowSummary row(Urn urn, String aspectName) {
    return new AspectRowSummary()
        .setRunId(RUN_ID)
        .setUrn(urn.toString())
        .setAspectName(aspectName)
        .setTimestamp(0L)
        .setMetadata("{}")
        .setVersion(0L)
        .setKeyAspect(false);
  }

  private static Aspect querySubjects(Urn subjectUrn) {
    return new Aspect(
        new QuerySubjects()
            .setSubjects(new QuerySubjectArray(new QuerySubject().setEntity(subjectUrn)))
            .data());
  }

  private <T> T awaitTask(Task<T> task) throws InterruptedException {
    parseqEngine.blockingRun(task);
    return task.get();
  }

  private void inject(final String fieldName, final Object value) throws Exception {
    final Field field = BatchIngestionRunResource.class.getDeclaredField(fieldName);
    field.setAccessible(true);
    field.set(resource, value);
  }
}
