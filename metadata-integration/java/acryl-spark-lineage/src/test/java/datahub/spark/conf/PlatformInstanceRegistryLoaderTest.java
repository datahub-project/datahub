package datahub.spark.conf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import com.sun.net.httpserver.HttpServer;
import com.typesafe.config.ConfigFactory;
import datahub.client.rest.RestEmitterConfig;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PlatformInstanceRegistryLoaderTest {

  private static final String PG = "postgres://pg.internal:5432";

  private HttpServer server;
  private final AtomicInteger requests = new AtomicInteger();
  private final AtomicReference<String> authorization = new AtomicReference<>();
  private volatile int status = 200;

  @BeforeEach
  void start() throws IOException {
    PlatformInstanceRegistryLoader.clearForTesting();
    String key = ConnectionKeys.connectionKey(PG, null, null).id();
    byte[] snapshot =
        ("{\"normalizerVersion\":1,\"entries\":[{\"platform\":\"postgres\",\"key\":\""
                + key
                + "\",\"instance\":\"pg_core\",\"env\":\"PROD\"}]}")
            .getBytes(StandardCharsets.UTF_8);
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        PlatformInstanceRegistryLoader.SNAPSHOT_PATH,
        exchange -> {
          requests.incrementAndGet();
          authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
          exchange.sendResponseHeaders(status, status == 200 ? snapshot.length : -1);
          if (status == 200) {
            exchange.getResponseBody().write(snapshot);
          }
          exchange.close();
        });
    server.start();
  }

  @AfterEach
  void stop() {
    server.stop(0);
    PlatformInstanceRegistryLoader.clearForTesting();
  }

  private RestEmitterConfig config() {
    return RestEmitterConfig.builder()
        .server("http://127.0.0.1:" + server.getAddress().getPort() + "/")
        .token("secret")
        .build();
  }

  @Test
  void loadsTheSnapshotOncePerServer() {
    PlatformInstanceRegistry first = PlatformInstanceRegistryLoader.load(config());
    PlatformInstanceRegistry second = PlatformInstanceRegistryLoader.load(config());

    assertEquals(
        "pg_core", first.lookup("postgres://pg.internal", "postgres", "app").get().instance());
    assertEquals(first, second);
    assertEquals(1, requests.get());
    assertEquals("Bearer secret", authorization.get());
  }

  @Test
  void serverWithoutTheRegistryResolvesNothing() {
    status = 404;

    PlatformInstanceRegistry registry = PlatformInstanceRegistryLoader.load(config());

    assertTrue(registry.lookup(PG, "postgres", null).isEmpty());
  }

  @Test
  void restEmitterAttachesTheRegistryUnlessTurnedOff() {
    RestDatahubEmitterConfig emitter = new RestDatahubEmitterConfig(config());

    SparkLineageConf on = SparkLineageConf.toSparkLineageConf(ConfigFactory.empty(), null, emitter);
    SparkLineageConf off =
        SparkLineageConf.toSparkLineageConf(
            ConfigFactory.parseMap(
                Map.of(SparkConfigParser.DATASET_RESOLVE_FROM_REGISTRY_KEY, "false")),
            null,
            emitter);

    assertTrue(on.getOpenLineageConf().getPlatformInstanceRegistry() != null);
    assertNull(off.getOpenLineageConf().getPlatformInstanceRegistry());
  }
}
