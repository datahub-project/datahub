package io.datahubproject.openlineage;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

import com.linkedin.common.FabricType;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import io.datahubproject.openlineage.converter.OpenLineageToDataHub;
import io.datahubproject.openlineage.dataset.ConnectionInstanceDetail;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry.Claim;
import io.datahubproject.openlineage.registry.SnapshotPlatformInstanceRegistry;
import io.openlineage.client.OpenLineage;
import java.net.URI;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.testng.annotations.Test;

public class PlatformInstanceRegistryTest {

  private static final OpenLineage OL =
      new OpenLineage(URI.create("https://github.com/OpenLineage/OpenLineage"));

  private static final String PG = "postgres://pg.internal:5432";
  private static final String GLUE_ARN = "arn:aws:glue:us-east-1:123456789012";

  private static SnapshotPlatformInstanceRegistry registry(Object... namespaceScopeClaim) {
    Map<String, Claim> claims = new HashMap<>();
    for (int i = 0; i < namespaceScopeClaim.length; i += 3) {
      ConnectionKeys.ConnectionKey key =
          ConnectionKeys.connectionKey(
              (String) namespaceScopeClaim[i], null, (String) namespaceScopeClaim[i + 1]);
      claims.put(
          SnapshotPlatformInstanceRegistry.index(key.platform(), key.id()),
          (Claim) namespaceScopeClaim[i + 2]);
    }
    return new SnapshotPlatformInstanceRegistry(claims);
  }

  private static DatasetUrn urn(
      String namespace, String name, DatahubOpenlineageConfig.DatahubOpenlineageConfigBuilder c) {
    OpenLineage.Dataset dataset =
        OL.newInputDatasetBuilder().namespace(namespace).name(name).build();
    return OpenLineageToDataHub.convertOpenlineageDatasetToDatasetUrn(dataset, c.build()).get();
  }

  @Test
  public void testUnmappedConnectionTakesTheClaimedInstanceAndEnv() {
    DatasetUrn urn =
        urn(
            PG,
            "app.public.orders",
            DatahubOpenlineageConfig.builder()
                .platformInstanceRegistry(registry(PG, null, new Claim("pg_core", "DEV"))));

    assertEquals(
        urn.toString(),
        "urn:li:dataset:(urn:li:dataPlatform:postgres,pg_core.app.public.orders,DEV)");
  }

  @Test
  public void testDatabaseScopedClaimWinsOverTheConnectionClaim() {
    DatahubOpenlineageConfig.DatahubOpenlineageConfigBuilder config =
        DatahubOpenlineageConfig.builder()
            .platformInstanceRegistry(
                registry(
                    PG,
                    null,
                    new Claim("pg_core", null),
                    PG,
                    "billing",
                    new Claim("pg_bill", null)));

    assertEquals(
        urn(PG, "billing.public.invoices", config).getDatasetNameEntity(),
        "pg_bill.billing.public.invoices");
    assertEquals(
        urn(PG, "app.public.orders", config).getDatasetNameEntity(), "pg_core.app.public.orders");
  }

  @Test
  public void testConfiguredInstanceWinsOverAClaim() {
    Map<String, ConnectionInstanceDetail> connections =
        Map.of(
            PG,
            ConnectionInstanceDetail.builder()
                .platformInstance(Optional.of("from_config"))
                .build());
    DatahubOpenlineageConfig.DatahubOpenlineageConfigBuilder config =
        DatahubOpenlineageConfig.builder()
            .connectionInstanceMap(connections)
            .platformInstanceRegistry(registry(PG, null, new Claim("pg_core", "DEV")));

    DatasetUrn urn = urn(PG, "app.public.orders", config);

    assertEquals(urn.getDatasetNameEntity(), "from_config.app.public.orders");
    assertEquals(urn.getOriginEntity(), FabricType.PROD);
  }

  @Test
  public void testClaimWithoutInstanceIsAHitAndExplicitEnvIsKept() {
    DatahubOpenlineageConfig.DatahubOpenlineageConfigBuilder config =
        DatahubOpenlineageConfig.builder()
            .commonDatasetPlatformInstance(null)
            .fabricType(FabricType.QA)
            .envExplicit(true)
            .platformInstanceRegistry(registry(PG, null, new Claim(null, "DEV")));

    DatasetUrn urn = urn(PG, "app.public.orders", config);

    assertEquals(urn.getDatasetNameEntity(), "app.public.orders");
    assertEquals(urn.getOriginEntity(), FabricType.QA);
  }

  @Test
  public void testGlueSymlinkResolvesThroughTheCatalogArn() {
    OpenLineage.Dataset dataset =
        OL.newInputDatasetBuilder()
            .namespace("s3://my-bucket")
            .name("/warehouse/sales.db/orders")
            .facets(
                OL.newDatasetFacetsBuilder()
                    .symlinks(
                        OL.newSymlinksDatasetFacet(
                            List.of(
                                OL.newSymlinksDatasetFacetIdentifiers(
                                    GLUE_ARN, "table/sales/orders", "TABLE"))))
                    .build())
            .build();
    DatahubOpenlineageConfig config =
        DatahubOpenlineageConfig.builder()
            .platformInstanceRegistry(registry(GLUE_ARN, null, new Claim("glue_east", null)))
            .build();

    DatasetUrn urn =
        OpenLineageToDataHub.convertOpenlineageDatasetToDatasetUrn(dataset, config).get();

    assertEquals(
        urn.toString(), "urn:li:dataset:(urn:li:dataPlatform:glue,glue_east.sales.orders,PROD)");
  }

  @Test
  public void testSnapshotJsonKeepsInstanceFreeClaims() {
    String key = ConnectionKeys.connectionKey(PG, null, null).id();
    SnapshotPlatformInstanceRegistry parsed =
        SnapshotPlatformInstanceRegistry.fromJson(
            "{\"normalizerVersion\":1,\"entries\":["
                + "{\"platform\":\"postgres\",\"key\":\""
                + key
                + "\",\"instance\":null,\"env\":\"PROD\"}]}");

    Claim claim = parsed.lookup(PG, null, "app").get();
    assertNull(claim.instance());
    assertEquals(claim.env(), "PROD");
  }
}
