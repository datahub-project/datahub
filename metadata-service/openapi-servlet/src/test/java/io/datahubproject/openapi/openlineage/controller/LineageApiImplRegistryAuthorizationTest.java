package io.datahubproject.openapi.openlineage.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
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
import com.linkedin.common.AuditStamp;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import com.linkedin.metadata.entity.EntityServiceImpl;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.openapi.openlineage.mapping.RunEventMapper;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry.Claim;
import io.datahubproject.openlineage.registry.SnapshotPlatformInstanceRegistry;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.openlineage.client.OpenLineage;
import java.lang.reflect.Field;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Predicate;
import org.mockito.ArgumentCaptor;
import org.mockito.stubbing.Answer;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.util.ReflectionTestUtils;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** A registry claim reaches an OpenLineage event only when its sender may read the claim. */
public class LineageApiImplRegistryAuthorizationTest {

  private static final OpenLineage OL =
      new OpenLineage(URI.create("https://github.com/OpenLineage/OpenLineage"));
  private static final String PG = "postgres://pg.internal:5432";
  private static final ConnectionKeys.ConnectionKey KEY = ConnectionKeys.connectionKey(PG, null);
  private static final String CLAIM_URN = "urn:li:dataPlatformConnection:" + KEY.id();

  private boolean previousRestApiAuthorization;

  @BeforeMethod
  public void enableRestApiAuthorization() throws Exception {
    // The flag is static and shared by every test class in this JVM, so restore it afterwards.
    previousRestApiAuthorization = AuthUtil.isRestApiAuthorizationEnabled();
    setRestApiAuthorizationEnabled(true);
  }

  @AfterMethod(alwaysRun = true)
  public void restore() throws Exception {
    setRestApiAuthorizationEnabled(previousRestApiAuthorization);
    AuthenticationContext.remove();
  }

  @Test
  public void testSenderWhoCanReadTheClaimGetsItsInstance() {
    assertTrue(ingested("reads-claim", resource -> true).contains("pg_core.app.public.orders"));
  }

  @Test
  public void testSenderWhoCannotReadTheClaimKeepsTheUrnWithoutIt() {
    String ingested = ingested("no-claim", resource -> !resource.equals(CLAIM_URN));

    assertTrue(ingested.contains("app.public.orders"));
    assertTrue(!ingested.contains("pg_core"));
  }

  /** Posts one event that reads a claimed Postgres table and returns every ingested aspect. */
  private static String ingested(String actor, Predicate<String> allowed) {
    AuthenticationContext.setAuthentication(
        new Authentication(new Actor(ActorType.USER, actor), ""));
    AuthorizerChain authorizer = mock(AuthorizerChain.class);
    Answer<AuthorizationResult> answer =
        invocation -> {
          AuthorizationRequest request = invocation.getArgument(0);
          String resource = request.getResourceSpec().map(EntitySpec::getEntity).orElse("");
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
    EntityServiceImpl entityService = mock(EntityServiceImpl.class);

    LineageApiImpl api = new LineageApiImpl();
    ReflectionTestUtils.setField(api, "_entityService", entityService);
    ReflectionTestUtils.setField(api, "_authorizerChain", authorizer);
    ReflectionTestUtils.setField(api, "request", new MockHttpServletRequest());
    ReflectionTestUtils.setField(
        api, "systemOperationContext", TestOperationContexts.systemContextNoSearchAuthorization());
    ReflectionTestUtils.setField(
        api,
        "_mappingConfig",
        RunEventMapper.MappingConfig.builder()
            .datahubConfig(
                DatahubOpenlineageConfig.builder()
                    .orchestrator("spark")
                    .platformInstanceRegistry(
                        new SnapshotPlatformInstanceRegistry(
                            Map.of(
                                SnapshotPlatformInstanceRegistry.index(KEY.platform(), KEY.id()),
                                new Claim("pg_core", null))))
                    .build())
            .build());

    api.postRunEventRaw(
        OL.newRunEventBuilder()
            .eventType(OpenLineage.RunEvent.EventType.COMPLETE)
            .eventTime(ZonedDateTime.now())
            .run(OL.newRunBuilder().runId(UUID.randomUUID()).build())
            .job(OL.newJobBuilder().namespace("spark").name("load_orders").build())
            .inputs(
                List.of(
                    OL.newInputDatasetBuilder().namespace(PG).name("app.public.orders").build()))
            .build());

    ArgumentCaptor<MetadataChangeProposal> mcps =
        ArgumentCaptor.forClass(MetadataChangeProposal.class);
    verify(entityService, atLeastOnce())
        .ingestProposal(
            any(OperationContext.class), mcps.capture(), any(AuditStamp.class), anyBoolean());
    StringBuilder all = new StringBuilder();
    for (MetadataChangeProposal mcp : mcps.getAllValues()) {
      all.append(mcp.getEntityUrn()).append('\n');
      if (mcp.hasAspect()) {
        all.append(mcp.getAspect().getValue().asString(StandardCharsets.UTF_8)).append('\n');
      }
    }
    return all.toString();
  }

  private static void setRestApiAuthorizationEnabled(boolean enabled) throws Exception {
    Field field = AuthUtil.class.getDeclaredField("isRestApiAuthorizationEnabled");
    field.setAccessible(true);
    field.setBoolean(null, enabled);
  }
}
