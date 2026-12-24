package io.datahubproject.openlineage;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.FabricType;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import io.datahubproject.openlineage.converter.OpenLineageToDataHub;
import io.datahubproject.openlineage.dataset.ConnectionInstanceDetail;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry.Claim;
import io.datahubproject.openlineage.registry.PlatformInstanceResolution;
import io.datahubproject.openlineage.registry.SnapshotPlatformInstanceRegistry;
import io.openlineage.client.OpenLineage;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.json.JSONArray;
import org.json.JSONObject;
import org.testng.annotations.Test;

public class PlatformInstanceRegistryTest {

  private static final OpenLineage OL =
      new OpenLineage(URI.create("https://github.com/OpenLineage/OpenLineage"));

  private static final String PG = "postgres://pg.internal:5432";
  private static final String GLUE_ARN = "arn:aws:glue:us-east-1:123456789012";

  private static SnapshotPlatformInstanceRegistry registry(String namespace, Claim claim) {
    ConnectionKeys.ConnectionKey key = ConnectionKeys.connectionKey(namespace, null);
    return new SnapshotPlatformInstanceRegistry(
        Map.of(SnapshotPlatformInstanceRegistry.index(key.platform(), key.id()), claim));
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
                .platformInstanceRegistry(registry(PG, new Claim("pg_core", "DEV"))));

    assertEquals(
        urn.toString(),
        "urn:li:dataset:(urn:li:dataPlatform:postgres,pg_core.app.public.orders,DEV)");
  }

  @Test
  public void testOneClaimCoversEveryDatabaseOnTheServer() {
    DatahubOpenlineageConfig.DatahubOpenlineageConfigBuilder config =
        DatahubOpenlineageConfig.builder()
            .platformInstanceRegistry(registry(PG, new Claim("pg_core", null)));

    assertEquals(
        urn(PG, "billing.public.invoices", config).getDatasetNameEntity(),
        "pg_core.billing.public.invoices");
    assertEquals(
        urn(PG, "app.public.orders", config).getDatasetNameEntity(), "pg_core.app.public.orders");
  }

  @Test
  public void testABrokenRegistryLeavesTheUrnAsWithoutOne() {
    // A LinkageError, as from a ConnectionKeys class that cannot load in a broken agent jar, must
    // cost the lookup only, never the dataset.
    DatasetUrn urn =
        urn(
            PG,
            "app.public.orders",
            DatahubOpenlineageConfig.builder()
                .platformInstanceRegistry(
                    (platform, connectionId) -> {
                      throw new NoClassDefFoundError("ConnectionKeys");
                    }));

    assertEquals(
        urn.toString(), "urn:li:dataset:(urn:li:dataPlatform:postgres,app.public.orders,PROD)");
  }

  @Test
  public void testAClaimLeavesDatasetsOnAnotherPlatformAlone() {
    // These namespaces keep their scheme as the URN platform, which no postgres claim can match.
    DatahubOpenlineageConfig.DatahubOpenlineageConfigBuilder config =
        DatahubOpenlineageConfig.builder()
            .platformInstanceRegistry(registry(PG, new Claim("pg_core", "DEV")));

    assertEquals(
        urn("postgresql://pg.internal:5432", "app.public.orders", config).toString(),
        "urn:li:dataset:(urn:li:dataPlatform:postgresql,app.public.orders,PROD)");
    assertEquals(
        urn("jdbc:postgresql://pg.internal:5432", "app.public.orders", config).toString(),
        "urn:li:dataset:(urn:li:dataPlatform:jdbc,app.public.orders,PROD)");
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
            .platformInstanceRegistry(registry(PG, new Claim("pg_core", "DEV")));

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
            .platformInstanceRegistry(registry(PG, new Claim(null, "DEV")));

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
            .platformInstanceRegistry(registry(GLUE_ARN, new Claim("glue_east", null)))
            .build();

    DatasetUrn urn =
        OpenLineageToDataHub.convertOpenlineageDatasetToDatasetUrn(dataset, config).get();

    assertEquals(
        urn.toString(), "urn:li:dataset:(urn:li:dataPlatform:glue,glue_east.sales.orders,PROD)");
  }

  @Test
  public void testAthenaArnNamespaceResolvesThroughTheAccountClaim() {
    String athenaArn = "arn:aws:athena:us-east-1:123456789012";

    DatasetUrn urn =
        urn(
            athenaArn + ":datacatalog/AwsDataCatalog",
            "sales.orders",
            DatahubOpenlineageConfig.builder()
                .platformInstanceRegistry(registry(athenaArn, new Claim("athena_east", null))));

    assertEquals(
        urn.toString(),
        "urn:li:dataset:(urn:li:dataPlatform:athena,athena_east.sales.orders,PROD)");
  }

  @Test
  public void testAnAthenaArnNamespaceWithoutAClaimKeepsItsUrn() {
    // Without a claim the URN stays as it was before the registry: the ARN is the platform.
    String namespace = "arn:aws:athena:us-east-1:123456789012:datacatalog/AwsDataCatalog";

    DatasetUrn noRegistry = urn(namespace, "sales.orders", DatahubOpenlineageConfig.builder());
    DatasetUrn miss =
        urn(
            namespace,
            "sales.orders",
            DatahubOpenlineageConfig.builder()
                .platformInstanceRegistry(
                    registry("arn:aws:athena:eu-west-1:123456789012", new Claim("other", null))));

    assertEquals(noRegistry.getPlatformEntity().getPlatformNameEntity(), namespace);
    assertEquals(miss, noRegistry);
  }

  @Test
  public void testAGlueArnDatasetNamedAsATablePathTakesTheGlueTableName() {
    // OpenLineage names a Glue table table/{database}/{table}; the Glue source names it
    // {database}.{table}, as the symlink path already does.
    DatasetUrn urn =
        urn(
            GLUE_ARN,
            "table/sales/orders",
            DatahubOpenlineageConfig.builder()
                .platformInstanceRegistry(registry(GLUE_ARN, new Claim("glue_east", null))));

    assertEquals(
        urn.toString(), "urn:li:dataset:(urn:li:dataPlatform:glue,glue_east.sales.orders,PROD)");
  }

  @Test
  public void testAGlueArnNamespaceResolvesThroughTheCatalogClaim() {
    DatasetUrn urn =
        urn(
            GLUE_ARN,
            "sales.orders",
            DatahubOpenlineageConfig.builder()
                .platformInstanceRegistry(registry(GLUE_ARN, new Claim("glue_east", null))));

    assertEquals(
        urn.toString(), "urn:li:dataset:(urn:li:dataPlatform:glue,glue_east.sales.orders,PROD)");
  }

  @Test
  public void testAnArnInsideAnotherNamespaceIsNotReadAsGlue() {
    String namespace = "postgres://db.example:5432/?application_name=" + GLUE_ARN;

    DatasetUrn urn =
        urn(
            namespace,
            "sales.orders",
            DatahubOpenlineageConfig.builder()
                .platformInstanceRegistry(registry(GLUE_ARN, new Claim("glue_east", null))));

    assertEquals(OpenLineageToDataHub.toConnectionKey(namespace), namespace);
    assertEquals(urn.getPlatformEntity().getPlatformNameEntity(), "postgres");
  }

  @Test
  public void testAnArnDatasetFollowsItsClaimThroughADisputeAndBack() {
    // The platform switch can go back: a claim that stops resolving (here, recipes on another
    // server) leaves the ARN as the platform until it resolves again.
    String athenaArn = "arn:aws:athena:us-east-1:123456789012";
    String namespace = athenaArn + ":datacatalog/AwsDataCatalog";
    ConnectionKeys.ConnectionKey key = ConnectionKeys.connectionKey(athenaArn, null);
    String index = SnapshotPlatformInstanceRegistry.index(key.platform(), key.id());
    Claim resolving = new Claim("athena_east", null);

    List<String> platforms = new ArrayList<>();
    for (SnapshotPlatformInstanceRegistry snapshot :
        List.of(
            new SnapshotPlatformInstanceRegistry(Map.of(index, resolving)),
            new SnapshotPlatformInstanceRegistry(
                Map.of(index, new Claim("athena_east", null, "sf-b uses athena_west"))),
            new SnapshotPlatformInstanceRegistry(
                Map.of(), Map.of(index, "sf-a uses athena_east, sf-b uses athena_west")),
            new SnapshotPlatformInstanceRegistry(Map.of(index, resolving)))) {
      platforms.add(
          urn(
                  namespace,
                  "sales.orders",
                  DatahubOpenlineageConfig.builder().platformInstanceRegistry(snapshot))
              .getPlatformEntity()
              .getPlatformNameEntity());
    }

    assertEquals(platforms, List.of("athena", "athena", namespace, "athena"));
  }

  @Test
  public void testGlueSymlinkInAnotherPartitionResolvesThroughTheCatalogArn() {
    String govArn = "arn:aws-us-gov:glue:us-gov-west-1:123456789012";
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
                                    govArn, "table/sales/orders", "TABLE"))))
                    .build())
            .build();
    DatahubOpenlineageConfig config =
        DatahubOpenlineageConfig.builder()
            .platformInstanceRegistry(registry(govArn, new Claim("glue_gov", null)))
            .build();

    DatasetUrn urn =
        OpenLineageToDataHub.convertOpenlineageDatasetToDatasetUrn(dataset, config).get();

    assertEquals(
        urn.toString(), "urn:li:dataset:(urn:li:dataPlatform:glue,glue_gov.sales.orders,PROD)");
  }

  @Test
  public void testGlueSymlinkInAnotherPartitionKeepsItsUrnWithoutAResolvingClaim() {
    // The registry is on, but nothing claims this catalog for the sender: the URN stays the one
    // the job emitted before the registry.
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
                                    "arn:aws-us-gov:glue:us-gov-west-1:123456789012",
                                    "table/sales/orders",
                                    "TABLE"))))
                    .build())
            .build();
    DatahubOpenlineageConfig config =
        DatahubOpenlineageConfig.builder()
            .platformInstanceRegistry(
                registry(
                    "arn:aws-us-gov:glue:us-gov-west-1:999999999999", new Claim("other", null)))
            .build();

    DatasetUrn urn =
        OpenLineageToDataHub.convertOpenlineageDatasetToDatasetUrn(dataset, config).get();

    assertEquals(urn.toString(), "urn:li:dataset:(urn:li:dataPlatform:hive,sales.orders,PROD)");
  }

  @Test
  public void testGlueSymlinkInAnotherPartitionIgnoresAMappingUntilItsClaimResolves() {
    // The table keeps the URN it had before the registry, so a mapping its ARN never matched then
    // must not start to apply. The ARN's lookup key has the commercial partition's form.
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
                                    "arn:aws-us-gov:glue:us-gov-west-1:123456789012",
                                    "table/sales/orders",
                                    "TABLE"))))
                    .build())
            .build();
    Map<String, ConnectionInstanceDetail> connections =
        Map.of(
            "arn:aws:glue:us-gov-west-1:123456789012",
            ConnectionInstanceDetail.builder()
                .platformInstance(Optional.of("glue_mapped"))
                .envName(Optional.of("DEV"))
                .build());

    DatasetUrn urn =
        OpenLineageToDataHub.convertOpenlineageDatasetToDatasetUrn(
                dataset,
                DatahubOpenlineageConfig.builder().connectionInstanceMap(connections).build())
            .get();

    assertEquals(urn.toString(), "urn:li:dataset:(urn:li:dataPlatform:hive,sales.orders,PROD)");
  }

  @Test
  public void testABrokenRegistryLeavesAGlueSymlinkAsWithoutOne() {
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
                                    "arn:aws-us-gov:glue:us-gov-west-1:123456789012",
                                    "table/sales/orders",
                                    "TABLE"))))
                    .build())
            .build();
    PlatformInstanceRegistry broken =
        (platform, connectionId) -> {
          throw new NoClassDefFoundError("ConnectionKeys");
        };

    DatasetUrn urn =
        OpenLineageToDataHub.convertOpenlineageDatasetToDatasetUrn(
                dataset,
                DatahubOpenlineageConfig.builder().platformInstanceRegistry(broken).build())
            .get();

    assertEquals(urn.toString(), "urn:li:dataset:(urn:li:dataPlatform:hive,sales.orders,PROD)");
  }

  @Test
  public void testGlueSymlinkInAnotherPartitionKeepsItsUrnWithoutTheRegistry() {
    // Before the registry only the commercial partition's ARN was read as Glue; a job that does
    // not use the registry keeps the URNs it already emits.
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
                                    "arn:aws-us-gov:glue:us-gov-west-1:123456789012",
                                    "table/sales/orders",
                                    "TABLE"))))
                    .build())
            .build();

    DatasetUrn urn =
        OpenLineageToDataHub.convertOpenlineageDatasetToDatasetUrn(
                dataset, DatahubOpenlineageConfig.builder().build())
            .get();

    assertEquals(urn.toString(), "urn:li:dataset:(urn:li:dataPlatform:hive,sales.orders,PROD)");
  }

  @Test
  public void testSnapshotJsonKeepsInstanceFreeClaims() {
    String key = ConnectionKeys.connectionKey(PG, null).id();
    SnapshotPlatformInstanceRegistry parsed =
        SnapshotPlatformInstanceRegistry.fromJson(
            "{\"normalizerVersion\":1,\"entries\":["
                + "{\"platform\":\"postgres\",\"key\":\""
                + key
                + "\",\"instance\":null,\"env\":\"PROD\"}]}");

    Claim claim = parsed.lookup(PG, null).get();
    assertNull(claim.instance());
    assertEquals(claim.env(), "PROD");
  }

  @Test
  public void testSnapshotJsonNamesTheRecipesOfAConflictedClaim() {
    String key = ConnectionKeys.connectionKey(PG, null).id();
    SnapshotPlatformInstanceRegistry parsed =
        SnapshotPlatformInstanceRegistry.fromJson(
            "{\"normalizerVersion\":1,\"entries\":[],\"conflicted\":["
                + "{\"platform\":\"postgres\",\"key\":\""
                + key
                + "\",\"dispute\":\"analytics uses pg_c; reporting uses no instance\"}]}");

    // Not a hit, but the job can say why it did not resolve.
    assertTrue(parsed.lookup(PG, null).isEmpty());
    assertEquals(
        parsed.conflict("postgres", key), "analytics uses pg_c; reporting uses no instance");
  }

  @Test
  public void testSnapshotJsonKeepsADisputedClaimResolvingAndSaysWhoDisagrees() {
    String key = ConnectionKeys.connectionKey(PG, null).id();
    SnapshotPlatformInstanceRegistry parsed =
        SnapshotPlatformInstanceRegistry.fromJson(
            "{\"normalizerVersion\":1,\"entries\":[{\"platform\":\"postgres\",\"key\":\""
                + key
                + "\",\"instance\":\"pg_core\",\"state\":\"ACTIVE\","
                + "\"dispute\":\"finance uses pg_fin\"}]}");

    // Still a hit: working lineage keeps its instance. The claim carries who disagrees.
    Claim claim = parsed.lookup(PG, null).orElseThrow();
    assertEquals(claim.instance(), "pg_core");
    assertEquals(claim.disputed(), "finance uses pg_fin");
  }

  @Test
  public void testAConfiguredInstanceNeverAsksWhyTheRegistryMissed() {
    AtomicInteger asked = new AtomicInteger();
    PlatformInstanceRegistry conflicted =
        new PlatformInstanceRegistry() {
          @Override
          public Claim get(String platform, String connectionId) {
            return null;
          }

          @Override
          public String conflict(String platform, String connectionId) {
            asked.incrementAndGet();
            return "recipes disagree on its platform instance";
          }
        };
    PlatformInstanceResolution.ResolvedEnv env =
        new PlatformInstanceResolution.ResolvedEnv("PROD", false);

    // The recipe's own instance wins, so the conflict is not this job's problem to report.
    assertEquals(
        PlatformInstanceResolution.resolve(conflicted, PG, "postgres", "pg_mine", env, "t")
            .platformInstance(),
        "pg_mine");
    assertEquals(asked.get(), 0);

    assertNull(
        PlatformInstanceResolution.resolve(conflicted, PG, "postgres", null, env, "t")
            .platformInstance());
    assertEquals(asked.get(), 1);
  }

  @Test
  public void testResolutionLadderMatchesTheSharedVectors() throws Exception {
    // The Python resolver reads these vectors too, so both build the same URN for a dataset.
    JSONArray cases =
        new JSONObject(
                Files.readString(
                    Path.of(
                        "../../../metadata-ingestion/tests/unit/connection_registry/"
                            + "namespace_test_vectors.json")))
            .getJSONArray("resolutionLadder");
    assertTrue(cases.length() > 0);
    String keyId = ConnectionKeys.connectionKey("pg.internal:5432", "postgres").id();
    for (int i = 0; i < cases.length(); i++) {
      JSONObject vector = cases.getJSONObject(i);
      JSONObject claimJson = vector.optJSONObject("claim");
      Claim claim =
          claimJson == null
              ? null
              : new Claim(
                  claimJson.isNull("instance") ? null : claimJson.getString("instance"),
                  claimJson.isNull("env") ? null : claimJson.getString("env"),
                  claimJson.getBoolean("disputed") ? "other uses pg_other" : null);
      boolean conflicted = vector.getBoolean("conflicted");
      PlatformInstanceRegistry registry =
          new PlatformInstanceRegistry() {
            @Override
            public Claim get(String platform, String connectionId) {
              return platform.equals("postgres") && connectionId.equals(keyId) ? claim : null;
            }

            @Override
            public String conflict(String platform, String connectionId) {
              return conflicted && platform.equals("postgres") && connectionId.equals(keyId)
                  ? "one uses pg_a, other uses pg_other"
                  : null;
            }
          };
      String configured =
          vector.isNull("configuredInstance") ? null : vector.getString("configuredInstance");

      PlatformInstanceResolution.Result result =
          PlatformInstanceResolution.resolve(
              registry,
              vector.getString("namespace"),
              vector.getString("platform"),
              configured,
              new PlatformInstanceResolution.ResolvedEnv(
                  vector.getString("env"), vector.getBoolean("envExplicit")),
              "dataset");

      JSONObject expect = vector.getJSONObject("expect");
      String name = vector.getString("name");
      assertEquals(
          result.platformInstance(),
          expect.isNull("instance") ? null : expect.getString("instance"),
          name);
      assertEquals(result.env(), expect.getString("env"), name);
      assertEquals(result.outcome(), outcome(expect.getString("outcome")), name);
    }
  }

  @Test
  public void testServerListsResolveAsTheSharedVectorsSay() throws Exception {
    // The Python resolver reads these cases too.
    JSONArray cases =
        new JSONObject(
                Files.readString(
                    Path.of(
                        "../../../metadata-ingestion/tests/unit/connection_registry/"
                            + "namespace_test_vectors.json")))
            .getJSONArray("serverLists");
    assertTrue(cases.length() > 0);
    for (int i = 0; i < cases.length(); i++) {
      JSONObject vector = cases.getJSONObject(i);
      String name = vector.getString("name");
      Map<String, Claim> claims = new HashMap<>();
      JSONObject claimsJson = vector.getJSONObject("claims");
      for (String namespace : claimsJson.keySet()) {
        JSONObject claim = claimsJson.getJSONObject(namespace);
        claims.put(
            namespace,
            new Claim(
                claim.getString("instance"),
                claim.getString("env"),
                claim.isNull("dispute") ? null : claim.getString("dispute")));
      }
      SnapshotPlatformInstanceRegistry claimed = brokers(claims);
      List<String> off =
          vector.getJSONArray("conflicted").toList().stream()
              .map(namespace -> ConnectionKeys.connectionKey((String) namespace, "kafka").id())
              .toList();
      PlatformInstanceRegistry registry =
          new PlatformInstanceRegistry() {
            @Override
            public Claim get(String platform, String connectionId) {
              return claimed.get(platform, connectionId);
            }

            @Override
            public String conflict(String platform, String connectionId) {
              return off.contains(connectionId) ? "recipes disagree" : null;
            }

            @Override
            public boolean isKnown(String platform, String connectionId) {
              return vector.optBoolean("complete", true)
                  || get(platform, connectionId) != null
                  || conflict(platform, connectionId) != null;
            }
          };

      PlatformInstanceResolution.Result result =
          PlatformInstanceResolution.resolve(
              registry,
              vector.getString("list"),
              "kafka",
              null,
              new PlatformInstanceResolution.ResolvedEnv("STG", false),
              "dataset");

      JSONObject expect = vector.optJSONObject("expect");
      assertEquals(
          result.platformInstance(), expect == null ? null : expect.getString("instance"), name);
      assertEquals(result.env(), expect == null ? "STG" : expect.getString("env"), name);
      if (!off.isEmpty()) {
        assertEquals(result.outcome(), PlatformInstanceResolution.Outcome.CONFLICTED, name);
      }
    }
  }

  @Test
  public void testAnIncompleteSnapshotKnowsOnlyTheConnectionsItLists() {
    String listed = "\"platform\": \"kafka\", \"key\": ";
    String body =
        "{\"complete\": %s, \"entries\": [{"
            + listed
            + "\"a\", \"instance\": \"kafka_core\"}], \"conflicted\": [{"
            + listed
            + "\"b\", \"dispute\": \"recipes disagree\"}]}";
    PlatformInstanceRegistry incomplete =
        SnapshotPlatformInstanceRegistry.fromJson(String.format(body, "false"));
    assertTrue(incomplete.isKnown("kafka", "a"));
    assertTrue(incomplete.isKnown("kafka", "b"));
    assertFalse(incomplete.isKnown("kafka", "c"));
    assertTrue(
        SnapshotPlatformInstanceRegistry.fromJson(String.format(body, "true"))
            .isKnown("kafka", "c"));
  }

  private static PlatformInstanceResolution.Outcome outcome(String name) {
    return switch (name) {
      case "configured" -> PlatformInstanceResolution.Outcome.CONFIGURED;
      case "drift" -> PlatformInstanceResolution.Outcome.DRIFT;
      case "registry" -> PlatformInstanceResolution.Outcome.REGISTRY;
      case "registryDisputed" -> PlatformInstanceResolution.Outcome.REGISTRY_DISPUTED;
      case "conflicted" -> PlatformInstanceResolution.Outcome.CONFLICTED;
      case "miss" -> PlatformInstanceResolution.Outcome.MISS;
      default -> throw new IllegalArgumentException("Unknown outcome " + name);
    };
  }

  private static SnapshotPlatformInstanceRegistry brokers(Map<String, Claim> claims) {
    Map<String, Claim> indexed = new HashMap<>();
    claims.forEach(
        (namespace, claim) -> {
          ConnectionKeys.ConnectionKey key = ConnectionKeys.connectionKey(namespace, "kafka");
          indexed.put(SnapshotPlatformInstanceRegistry.index(key.platform(), key.id()), claim);
        });
    return new SnapshotPlatformInstanceRegistry(indexed);
  }

  @Test
  public void aBrokerListResolvesThroughTheBrokersItsClusterClaimed() {
    // The Kafka source claims each broker it bootstraps from, not the list a client names.
    Claim cluster = new Claim("kafka_core", "PROD");
    PlatformInstanceRegistry registry =
        brokers(Map.of("kafka://b1.internal:9092", cluster, "kafka://b2.internal:9092", cluster));

    assertEquals(
        registry.lookup("kafka://b2.internal:9092,b3.internal:9092", "kafka"),
        Optional.of(cluster));
  }

  @Test
  public void anEventNamingABrokerListResolvesThroughItsClaimedBrokers() {
    // Events reach the registry through PlatformInstanceResolution, not lookup().
    Claim cluster = new Claim("kafka_core", "PROD");
    PlatformInstanceRegistry registry =
        brokers(Map.of("kafka://b1.internal:9092", cluster, "kafka://b2.internal:9092", cluster));

    PlatformInstanceResolution.Result result =
        PlatformInstanceResolution.resolve(
            registry,
            "kafka://b1.internal:9092,b2.internal:9092",
            "kafka",
            null,
            new PlatformInstanceResolution.ResolvedEnv("PROD", false),
            "t");

    assertEquals(result.platformInstance(), "kafka_core");
  }

  @Test
  public void aBrokerListWithAConflictedBrokerDoesNotResolve() {
    Claim cluster = new Claim("kafka_core", "PROD");
    SnapshotPlatformInstanceRegistry claimed = brokers(Map.of("kafka://b1.internal:9092", cluster));
    String conflictedBroker =
        ConnectionKeys.connectionKey("kafka://b2.internal:9092", "kafka").id();
    PlatformInstanceRegistry registry =
        new PlatformInstanceRegistry() {
          @Override
          public Claim get(String platform, String connectionId) {
            return claimed.get(platform, connectionId);
          }

          @Override
          public String conflict(String platform, String connectionId) {
            return connectionId.equals(conflictedBroker)
                ? "recipes disagree on its platform instance"
                : null;
          }
        };
    String list = "kafka://b1.internal:9092,b2.internal:9092";

    // Recipes disagree on b2, so the cluster's instance is not settled.
    assertTrue(registry.lookup(list, "kafka").isEmpty());
    assertEquals(
        PlatformInstanceResolution.resolve(
                registry,
                list,
                "kafka",
                null,
                new PlatformInstanceResolution.ResolvedEnv("PROD", false),
                "t")
            .outcome(),
        PlatformInstanceResolution.Outcome.CONFLICTED);
  }

  @Test
  public void aBrokerListWhoseBrokersDisagreeDoesNotResolve() {
    PlatformInstanceRegistry registry =
        brokers(
            Map.of(
                "kafka://b1.internal:9092", new Claim("kafka_core", "PROD"),
                "kafka://b2.internal:9092", new Claim("kafka_edge", "PROD")));

    assertTrue(registry.lookup("kafka://b1.internal:9092,b2.internal:9092", "kafka").isEmpty());
  }

  @Test
  public void theGoldenSnapshotParsesAsThePythonClientParsesIt() throws Exception {
    // The same block pins PlatformInstanceResolver.from_snapshot in the Python client.
    JSONObject vectors =
        new JSONObject(
                Files.readString(
                    Path.of(
                        "../../../metadata-ingestion/tests/unit/connection_registry/"
                            + "namespace_test_vectors.json")))
            .getJSONObject("snapshotParsing");
    JSONObject snapshot = vectors.getJSONObject("snapshot");
    for (String list : List.of("entries", "conflicted")) {
      JSONArray raws = snapshot.getJSONArray(list);
      for (int i = 0; i < raws.length(); i++) {
        JSONObject raw = raws.getJSONObject(i);
        if (raw.has("namespace")) {
          raw.put("key", ConnectionKeys.connectionKey((String) raw.remove("namespace"), null).id());
        }
      }
    }
    SnapshotPlatformInstanceRegistry registry =
        SnapshotPlatformInstanceRegistry.fromJson(snapshot.toString());

    JSONArray cases = vectors.getJSONArray("expect");
    for (int i = 0; i < cases.length(); i++) {
      JSONObject expected = cases.getJSONObject(i);
      String namespace = expected.getString("namespace");
      Optional<Claim> found = registry.lookup(namespace, null);
      assertEquals(found.isPresent(), expected.getBoolean("resolves"), namespace);
      if (found.isPresent()) {
        assertEquals(
            found.get().instance(),
            expected.isNull("instance") ? null : expected.getString("instance"),
            namespace);
        assertEquals(
            found.get().env(),
            expected.isNull("env") ? null : expected.getString("env"),
            namespace);
        assertEquals(found.get().disputed() != null, expected.getBoolean("disputed"), namespace);
      } else {
        ConnectionKeys.ConnectionKey key = ConnectionKeys.connectionKey(namespace, null);
        assertEquals(
            registry.conflict(key.platform(), key.id()) != null,
            expected.getBoolean("conflicted"),
            namespace);
      }
    }
  }
}
