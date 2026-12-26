package io.datahubproject.openapi.openlineage.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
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
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import com.linkedin.metadata.entity.EntityServiceImpl;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.openapi.openlineage.config.DatahubOpenlineageProperties;
import io.datahubproject.openapi.openlineage.mapping.RunEventMapper;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry.Claim;
import io.datahubproject.openlineage.registry.SnapshotPlatformInstanceRegistry;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineageClientUtils;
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
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** A registry claim reaches an OpenLineage event only when its sender may read the claim. */
public class LineageApiImplRegistryAuthorizationTest {

  private static final OpenLineage OL =
      new OpenLineage(URI.create("https://github.com/OpenLineage/OpenLineage"));
  private static final String PG = "postgres://pg.internal:5432";
  private static final String GLUE_ARN = "arn:aws:glue:us-east-1:123456789012";
  private static final ConnectionKeys.ConnectionKey PG_KEY = ConnectionKeys.connectionKey(PG, null);
  private static final ConnectionKeys.ConnectionKey GLUE_KEY =
      ConnectionKeys.connectionKey(GLUE_ARN, null);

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

  @Test(dataProvider = "endpoints")
  public void testSenderWhoCanReadTheClaimGetsItsInstance(boolean batch) {
    Endpoint endpoint = new Endpoint(Map.of("reads-claims", resource -> true));

    assertTrue(
        endpoint
            .post(batch, "reads-claims", postgresTable())
            .contains("pg_core.app.public.orders"));
  }

  @Test(dataProvider = "endpoints")
  public void testSenderWhoCannotReadTheClaimKeepsTheUrnWithoutIt(boolean batch) {
    Endpoint endpoint =
        new Endpoint(Map.of("no-claims", resource -> !resource.equals(claimUrn(PG_KEY))));

    String ingested = endpoint.post(batch, "no-claims", postgresTable());

    assertTrue(ingested.contains("app.public.orders"));
    assertFalse(ingested.contains("pg_core"));
  }

  @Test(dataProvider = "endpoints")
  public void testOneSendersResolvedAliasDoesNotReachTheNext(boolean batch) {
    // One endpoint and config serve both senders, as in GMS.
    Endpoint endpoint =
        new Endpoint(
            Map.of(
                "reads-claims",
                resource -> true,
                "no-claims",
                resource -> !resource.equals(claimUrn(GLUE_KEY))));

    String first = endpoint.post(batch, "reads-claims", s3Table(true));
    String second = endpoint.post(batch, "no-claims", s3Table(false));

    assertTrue(first.contains("glue_east.sales.orders"));
    assertFalse(second.contains("glue_east"));
    assertFalse(second.contains("dataPlatform:glue"));
  }

  /** Whether the event is sent to the batch endpoint, which has its own conversion path. */
  @DataProvider
  private static Object[][] endpoints() {
    return new Object[][] {{false}, {true}};
  }

  private static String claimUrn(ConnectionKeys.ConnectionKey key) {
    return "urn:li:dataPlatformConnection:" + key.id();
  }

  private static OpenLineage.InputDataset postgresTable() {
    return OL.newInputDatasetBuilder().namespace(PG).name("app.public.orders").build();
  }

  /** An S3 path that Spark read through a Glue table, with or without the Glue symlink. */
  private static OpenLineage.InputDataset s3Table(boolean withGlueSymlink) {
    OpenLineage.InputDatasetBuilder dataset =
        OL.newInputDatasetBuilder().namespace("s3://my-bucket").name("/warehouse/sales.db/orders");
    if (withGlueSymlink) {
      dataset.facets(
          OL.newDatasetFacetsBuilder()
              .symlinks(
                  OL.newSymlinksDatasetFacet(
                      List.of(
                          OL.newSymlinksDatasetFacetIdentifiers(
                              GLUE_ARN, "table/sales/orders", "TABLE"))))
              .build());
    }
    return dataset.build();
  }

  /** One OpenLineage endpoint whose authorizer allows each actor the resources it accepts. */
  private static final class Endpoint {
    private final LineageApiImpl api = new LineageApiImpl();
    private final EntityServiceImpl entityService = mock(EntityServiceImpl.class);

    Endpoint(Map<String, Predicate<String>> policies) {
      AuthorizerChain authorizer = mock(AuthorizerChain.class);
      Answer<AuthorizationResult> answer =
          invocation -> {
            AuthorizationRequest request = invocation.getArgument(0);
            String actor = UrnUtils.getUrn(request.getActorUrn()).getId();
            String resource = request.getResourceSpec().map(EntitySpec::getEntity).orElse("");
            return new AuthorizationResult(
                request,
                policies.getOrDefault(actor, r -> false).test(resource)
                    ? AuthorizationResult.Type.ALLOW
                    : AuthorizationResult.Type.DENY,
                "");
          };
      when(authorizer.authorize(any(AuthorizationRequest.class))).thenAnswer(answer);
      when(authorizer.authorize(
              any(AuthorizationRequest.class), any(Map.class), any(OperationContext.class)))
          .thenAnswer(answer);

      ReflectionTestUtils.setField(api, "_entityService", entityService);
      ReflectionTestUtils.setField(api, "_authorizerChain", authorizer);
      ReflectionTestUtils.setField(api, "_properties", new DatahubOpenlineageProperties());
      ReflectionTestUtils.setField(api, "request", new MockHttpServletRequest());
      ReflectionTestUtils.setField(
          api,
          "systemOperationContext",
          TestOperationContexts.systemContextNoSearchAuthorization());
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
                                  SnapshotPlatformInstanceRegistry.index(
                                      PG_KEY.platform(), PG_KEY.id()),
                                  new Claim("pg_core", null),
                                  SnapshotPlatformInstanceRegistry.index(
                                      GLUE_KEY.platform(), GLUE_KEY.id()),
                                  new Claim("glue_east", null))))
                      .build())
              .build());
    }

    /** Posts one event as {@code actor} and returns every URN and aspect it ingested. */
    String post(boolean batch, String actor, OpenLineage.InputDataset input) {
      AuthenticationContext.setAuthentication(
          new Authentication(new Actor(ActorType.USER, actor), ""));
      clearInvocations(entityService);
      OpenLineage.RunEvent event =
          OL.newRunEventBuilder()
              .eventType(OpenLineage.RunEvent.EventType.COMPLETE)
              .eventTime(ZonedDateTime.now())
              .run(OL.newRunBuilder().runId(UUID.randomUUID()).build())
              .job(OL.newJobBuilder().namespace("spark").name("load_orders").build())
              .inputs(List.of(input))
              .build();
      String body = OpenLineageClientUtils.toJson(event);
      if (batch) {
        api.postEventBatchRaw("[" + body + "]");
      } else {
        api.postRunEventRaw(body);
      }

      ArgumentCaptor<AspectsBatch> ingested = ArgumentCaptor.forClass(AspectsBatch.class);
      verify(entityService, atLeastOnce())
          .ingestProposal(any(OperationContext.class), ingested.capture(), anyBoolean());
      StringBuilder all = new StringBuilder();
      ingested.getAllValues().stream()
          .flatMap(aspects -> aspects.getMCPItems().stream())
          .map(MCPItem::getMetadataChangeProposal)
          .forEach(
              mcp -> {
                all.append(mcp.getEntityUrn()).append('\n');
                if (mcp.hasAspect()) {
                  all.append(mcp.getAspect().getValue().asString(StandardCharsets.UTF_8))
                      .append('\n');
                }
              });
      return all.toString();
    }
  }

  private static void setRestApiAuthorizationEnabled(boolean enabled) throws Exception {
    Field field = AuthUtil.class.getDeclaredField("isRestApiAuthorizationEnabled");
    field.setAccessible(true);
    field.setBoolean(null, enabled);
  }
}
