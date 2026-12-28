package datahub.spark.conf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import com.sun.net.httpserver.HttpServer;
import com.typesafe.config.ConfigFactory;
import datahub.client.rest.RestEmitter;
import datahub.client.rest.RestEmitterConfig;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hc.client5.http.impl.async.HttpAsyncClientBuilder;
import org.apache.hc.client5.http.impl.async.HttpAsyncClients;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PlatformInstanceRegistryLoaderTest {

  private static final String PG = "postgres://pg.internal:5432";
  private static final String SPLIT = "postgres://pg-split.internal:5432";
  private static final String BROKER = "kafka://broker-1.internal:9092";
  private static final String BROKER_LIST = "kafka://broker-1.internal:9092,broker-2.internal:9092";
  private static final String ETAG = "\"v1\"";

  private HttpServer server;
  private final AtomicInteger requests = new AtomicInteger();
  private final AtomicReference<String> authorization = new AtomicReference<>();
  private final AtomicReference<String> ifNoneMatch = new AtomicReference<>();
  private final AtomicInteger notModified = new AtomicInteger();
  private volatile int status = 200;
  private volatile boolean complete = true;
  private volatile Runnable beforeAnswering = () -> {};

  @BeforeEach
  void start() throws IOException {
    PlatformInstanceRegistryLoader.clearForTesting();
    String key = ConnectionKeys.connectionKey(PG, null).id();
    String splitKey = ConnectionKeys.connectionKey(SPLIT, null).id();
    String brokerKey = ConnectionKeys.connectionKey(BROKER, null).id();
    String body =
        "\"normalizerVersion\":1,\"entries\":[{\"platform\":\"postgres\",\"key\":\""
            + key
            + "\",\"instance\":\"pg_core\",\"env\":\"PROD\"},"
            + "{\"platform\":\"kafka\",\"key\":\""
            + brokerKey
            + "\",\"instance\":\"events\",\"env\":\"PROD\"}],"
            + "\"conflicted\":[{\"platform\":\"postgres\",\"key\":\""
            + splitKey
            + "\",\"dispute\":\"recipe_a uses pg_a; recipe_b uses pg_b\"}]}";
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        PlatformInstanceRegistryLoader.SNAPSHOT_PATH,
        exchange -> {
          requests.incrementAndGet();
          beforeAnswering.run();
          authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
          ifNoneMatch.set(exchange.getRequestHeaders().getFirst("If-None-Match"));
          byte[] snapshot =
              ("{\"complete\":" + complete + "," + body).getBytes(StandardCharsets.UTF_8);
          if (status == 200 && ETAG.equals(ifNoneMatch.get())) {
            notModified.incrementAndGet();
            exchange.getResponseHeaders().set("ETag", ETAG);
            exchange.sendResponseHeaders(304, -1);
            exchange.close();
            return;
          }
          if (status == 200) {
            exchange.getResponseHeaders().set("ETag", ETAG);
          }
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
    return config("secret");
  }

  private RestEmitterConfig config(String token) {
    return RestEmitterConfig.builder()
        .server("http://127.0.0.1:" + server.getAddress().getPort() + "/")
        .token(token)
        .build();
  }

  @Test
  void loadsTheSnapshotOncePerServer() {
    PlatformInstanceRegistry first = PlatformInstanceRegistryLoader.load(config());
    PlatformInstanceRegistry second = PlatformInstanceRegistryLoader.load(config());

    assertEquals("pg_core", first.lookup("postgres://pg.internal", "postgres").get().instance());
    assertEquals(first, second);
    assertEquals(1, requests.get());
    assertEquals("Bearer secret", authorization.get());
  }

  @Test
  void theLoadedRegistrySaysWhyAConflictedConnectionDoesNotResolve() {
    PlatformInstanceRegistry registry = PlatformInstanceRegistryLoader.load(config());
    String splitKey = ConnectionKeys.connectionKey(SPLIT, null).id();

    assertTrue(registry.lookup(SPLIT, "postgres").isEmpty());
    String conflict = registry.conflict("postgres", splitKey);
    assertTrue(conflict != null && conflict.contains("recipe_b"), String.valueOf(conflict));
  }

  @Test
  void aServerListResolvesOnlyWhenTheSnapshotShowsEveryServer() {
    assertEquals(
        "events",
        PlatformInstanceRegistryLoader.load(config())
            .lookup(BROKER_LIST, "kafka")
            .get()
            .instance());

    // This token may not read every claim, so the second broker may have one it cannot see.
    complete = false;
    PlatformInstanceRegistry restricted = PlatformInstanceRegistryLoader.load(config("restricted"));
    assertTrue(restricted.lookup(BROKER_LIST, "kafka").isEmpty());
    assertEquals("events", restricted.lookup(BROKER, "kafka").get().instance());
  }

  @Test
  void aShorterRefreshIntervalRefreshesSooner() throws Exception {
    AtomicLong now = new AtomicLong(1_000);
    PlatformInstanceRegistryLoader.clock = now::get;
    long twoMinutes = 2 * 60_000L;
    PlatformInstanceRegistry registry = PlatformInstanceRegistryLoader.load(config(), twoMinutes);

    now.addAndGet(twoMinutes);
    registry.lookup(PG, "postgres");
    awaitRequests(2);
    PlatformInstanceRegistryLoader.awaitRefresherForTesting();
    assertEquals(2, requests.get());
  }

  @Test
  void aLongerRefreshIntervalIsKept() throws Exception {
    AtomicLong now = new AtomicLong(1_000);
    PlatformInstanceRegistryLoader.clock = now::get;
    long thirtyMinutes = 30 * 60_000L;
    PlatformInstanceRegistry registry =
        PlatformInstanceRegistryLoader.load(config(), thirtyMinutes);

    now.addAndGet(PlatformInstanceRegistryLoader.REFRESH_AFTER_MILLIS);
    registry.lookup(PG, "postgres");
    PlatformInstanceRegistryLoader.awaitRefresherForTesting();
    assertEquals(1, requests.get());

    now.addAndGet(thirtyMinutes - PlatformInstanceRegistryLoader.REFRESH_AFTER_MILLIS);
    registry.lookup(PG, "postgres");
    awaitRequests(2);
  }

  @Test
  void aShorterIntervalFromALaterApplicationMovesTheCurrentDeadline() throws Exception {
    AtomicLong now = new AtomicLong(1_000);
    PlatformInstanceRegistryLoader.clock = now::get;
    long twoMinutes = 2 * 60_000L;
    PlatformInstanceRegistry first = PlatformInstanceRegistryLoader.load(config(), 30 * 60_000L);
    PlatformInstanceRegistryLoader.load(config(), twoMinutes);

    now.addAndGet(twoMinutes);
    first.lookup(PG, "postgres");
    awaitRequests(2);
  }

  @Test
  void anApplicationThatStartsAfterTheSnapshotExpiredDoesNotUseIt() {
    AtomicLong now = new AtomicLong(1_000);
    PlatformInstanceRegistryLoader.clock = now::get;
    PlatformInstanceRegistryLoader.load(config());

    // The token may no longer read the claims the expired snapshot holds.
    status = 403;
    now.addAndGet(PlatformInstanceRegistryLoader.REFRESH_AFTER_MILLIS);
    PlatformInstanceRegistry later = PlatformInstanceRegistryLoader.load(config());

    assertTrue(later.lookup(PG, "postgres").isEmpty());
    assertEquals(2, requests.get());
  }

  @Test
  void anApplicationThatStartsDuringAnOutageKeepsTheExpiredSnapshot() {
    AtomicLong now = new AtomicLong(1_000);
    PlatformInstanceRegistryLoader.clock = now::get;
    PlatformInstanceRegistryLoader.load(config());

    status = 500;
    now.addAndGet(PlatformInstanceRegistryLoader.REFRESH_AFTER_MILLIS);
    PlatformInstanceRegistry second = PlatformInstanceRegistryLoader.load(config());
    // Until the retry is due, applications that start do not each wait for the server.
    PlatformInstanceRegistryLoader.load(config());

    assertEquals("pg_core", second.lookup(PG, "postgres").get().instance());
    assertEquals(2, requests.get());
  }

  @Test
  void aQueuedRefreshIsSkippedWhenAStartingApplicationAlreadyFetched() throws Exception {
    AtomicLong now = new AtomicLong(1_000);
    PlatformInstanceRegistryLoader.clock = now::get;
    CountDownLatch held = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    PlatformInstanceRegistryLoader.refusalWarnings =
        message -> {
          held.countDown();
          try {
            release.await(10, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    PlatformInstanceRegistry other = PlatformInstanceRegistryLoader.load(config("other"));
    PlatformInstanceRegistry shared = PlatformInstanceRegistryLoader.load(config());
    now.addAndGet(PlatformInstanceRegistryLoader.REFRESH_AFTER_MILLIS);

    // The other token's refused refresh holds the one refresh thread, so this one waits in line.
    try {
      status = 403;
      other.lookup(PG, "postgres");
      assertTrue(held.await(10, TimeUnit.SECONDS));
      status = 200;
      shared.lookup(PG, "postgres");
      PlatformInstanceRegistryLoader.load(config());
      assertEquals(4, requests.get());
    } finally {
      release.countDown();
    }
    PlatformInstanceRegistryLoader.awaitRefresherForTesting();
    assertEquals(4, requests.get());
  }

  @Test
  void aStartInterruptedWhileSendingDoesNotTurnTheRegistryOffForTheNextOne() {
    Thread.currentThread().interrupt();
    PlatformInstanceRegistryLoader.load(config());
    assertTrue(Thread.interrupted(), "the interrupt should be left for the caller");

    PlatformInstanceRegistry next = PlatformInstanceRegistryLoader.load(config());

    assertEquals("pg_core", next.lookup(PG, "postgres").get().instance());
  }

  @Test
  void aStartInterruptedWhileWaitingDoesNotTurnTheRegistryOffForTheNextOne() {
    Thread starting = Thread.currentThread();
    CountDownLatch release = new CountDownLatch(1);
    beforeAnswering =
        () -> {
          starting.interrupt();
          try {
            release.await(10, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    try {
      PlatformInstanceRegistryLoader.load(config());
    } finally {
      beforeAnswering = () -> {};
      release.countDown();
    }
    assertTrue(Thread.interrupted(), "the interrupt should be left for the caller");

    PlatformInstanceRegistry next = PlatformInstanceRegistryLoader.load(config());

    assertEquals("pg_core", next.lookup(PG, "postgres").get().instance());
  }

  @Test
  void serverWithoutTheRegistryResolvesNothing() {
    status = 404;

    PlatformInstanceRegistry registry = PlatformInstanceRegistryLoader.load(config());

    assertTrue(registry.lookup(PG, "postgres").isEmpty());
  }

  @Test
  void aServerWithoutTheRegistryIsNotPolledEveryMinute() throws Exception {
    AtomicLong now = new AtomicLong(1_000);
    PlatformInstanceRegistryLoader.clock = now::get;
    status = 404;
    PlatformInstanceRegistry registry = PlatformInstanceRegistryLoader.load(config());

    now.addAndGet(PlatformInstanceRegistryLoader.REFRESH_AFTER_MILLIS);
    registry.lookup(PG, "postgres");
    awaitRequests(2);
    PlatformInstanceRegistryLoader.awaitRefresherForTesting();

    // A second 404 is still a server without the registry, not a transient error.
    now.addAndGet(PlatformInstanceRegistryLoader.RETRY_AFTER_MILLIS);
    registry.lookup(PG, "postgres");
    PlatformInstanceRegistryLoader.awaitRefresherForTesting();
    assertEquals(2, requests.get());
  }

  @Test
  void theRegistryClientDoesNotReuseTheJobsHttpClientBuilder() {
    HttpAsyncClientBuilder jobBuilder = HttpAsyncClients.custom();
    RestEmitterConfig jobConfig =
        RestEmitterConfig.builder()
            .server("http://127.0.0.1:" + server.getAddress().getPort() + "/")
            .token("secret")
            .asyncHttpClientBuilder(jobBuilder)
            .build();
    List<RestEmitterConfig> seen = new ArrayList<>();
    PlatformInstanceRegistryLoader.emitterFactory =
        emitterConfig -> {
          seen.add(emitterConfig);
          return new RestEmitter(emitterConfig);
        };

    PlatformInstanceRegistry registry = PlatformInstanceRegistryLoader.load(jobConfig);

    // RestEmitter's constructor configures the builder it is given; sharing the job's would
    // change the job emitter's retries, timeouts and connection pool.
    assertEquals(1, seen.size());
    assertTrue(seen.get(0).getAsyncHttpClientBuilder() != jobBuilder);
    assertEquals(jobConfig.getServer(), seen.get(0).getServer());
    assertEquals("pg_core", registry.lookup(PG, "postgres").get().instance());
    assertEquals("Bearer secret", authorization.get());
  }

  @Test
  void theEntryLoadedLongestAgoIsEvictedAndItsClientClosed() throws Exception {
    List<RestEmitter> created = new ArrayList<>();
    PlatformInstanceRegistryLoader.emitterFactory =
        emitterConfig -> {
          RestEmitter emitter = spy(new RestEmitter(emitterConfig));
          created.add(emitter);
          return emitter;
        };

    List<PlatformInstanceRegistry> registries = new ArrayList<>();
    for (int i = 0; i <= PlatformInstanceRegistryLoader.MAX_ENTRIES; i++) {
      registries.add(PlatformInstanceRegistryLoader.load(config("token-" + i)));
    }
    PlatformInstanceRegistryLoader.awaitRefresherForTesting();

    verify(created.get(0)).close();
    // An application holding the evicted entry keeps resolving.
    assertEquals("pg_core", registries.get(0).lookup(PG, "postgres").get().instance());
    verify(created.get(1), never()).close();
  }

  @Test
  void aRefreshAfterEvictionClosesTheClientItOpens() throws Exception {
    AtomicLong now = new AtomicLong(1_000);
    PlatformInstanceRegistryLoader.clock = now::get;
    List<RestEmitter> created = new ArrayList<>();
    PlatformInstanceRegistryLoader.emitterFactory =
        emitterConfig -> {
          RestEmitter emitter = spy(new RestEmitter(emitterConfig));
          created.add(emitter);
          return emitter;
        };
    PlatformInstanceRegistry evicted = PlatformInstanceRegistryLoader.load(config("token-0"));
    for (int i = 1; i <= PlatformInstanceRegistryLoader.MAX_ENTRIES; i++) {
      PlatformInstanceRegistryLoader.load(config("token-" + i));
    }
    PlatformInstanceRegistryLoader.awaitRefresherForTesting();
    int clients = created.size();

    // The application holding the evicted view resolves after its snapshot is due a refresh.
    now.addAndGet(PlatformInstanceRegistryLoader.REFRESH_AFTER_MILLIS);
    evicted.lookup(PG, "postgres");
    PlatformInstanceRegistryLoader.awaitRefresherForTesting();

    assertEquals(clients + 1, created.size());
    verify(created.get(clients)).close();
    assertEquals("pg_core", evicted.lookup(PG, "postgres").get().instance());
  }

  @Test
  void applicationsThatDifferInTlsVerificationDoNotShareAClient() {
    RestEmitterConfig verified = config();
    RestEmitterConfig unverified =
        RestEmitterConfig.builder()
            .server(verified.getServer())
            .token(verified.getToken())
            .disableSslVerification(true)
            .build();

    PlatformInstanceRegistryLoader.load(unverified);
    PlatformInstanceRegistryLoader.load(verified);

    assertEquals(2, requests.get());
  }

  @Test
  void applicationsWithDifferentTokensDoNotShareASnapshot() {
    PlatformInstanceRegistryLoader.load(config("token-a"));
    assertEquals("Bearer token-a", authorization.get());

    PlatformInstanceRegistryLoader.load(config("token-b"));

    assertEquals(2, requests.get());
    assertEquals("Bearer token-b", authorization.get());
  }

  @Test
  void aLinkageErrorFailsOpenAndIsNotRetriedOnEveryLookup() {
    AtomicLong now = new AtomicLong(1_000);
    PlatformInstanceRegistryLoader.clock = now::get;
    AtomicInteger attempts = new AtomicInteger();
    PlatformInstanceRegistryLoader.emitterFactory =
        config -> {
          attempts.incrementAndGet();
          throw new NoClassDefFoundError("a class missing from the job's classpath");
        };

    PlatformInstanceRegistry registry = PlatformInstanceRegistryLoader.load(config());
    assertTrue(registry.lookup(PG, "postgres").isEmpty());
    registry.lookup(PG, "postgres");

    assertEquals(1, attempts.get());
  }

  @Test
  void anErrorOutsideLinkageFailsOpenInsteadOfStoppingTheListener() {
    // A StackOverflowError from a deeply nested snapshot, say: the job must keep emitting
    // lineage.
    PlatformInstanceRegistryLoader.emitterFactory =
        config -> {
          throw new StackOverflowError();
        };

    PlatformInstanceRegistry registry = PlatformInstanceRegistryLoader.load(config());

    assertTrue(registry.lookup(PG, "postgres").isEmpty());
  }

  @Test
  void aFailedFetchIsRetriedLater() throws InterruptedException {
    AtomicLong now = new AtomicLong(1_000);
    PlatformInstanceRegistryLoader.clock = now::get;
    status = 500;
    PlatformInstanceRegistry registry = PlatformInstanceRegistryLoader.load(config());
    assertTrue(registry.lookup(PG, "postgres").isEmpty());

    status = 200;
    now.addAndGet(PlatformInstanceRegistryLoader.RETRY_AFTER_MILLIS);

    assertEquals("pg_core", awaitInstance(registry));
    assertEquals(2, requests.get());
  }

  @Test
  void aLoadedSnapshotIsRefreshedAndKeptWhenARefreshFails() throws InterruptedException {
    AtomicLong now = new AtomicLong(1_000);
    PlatformInstanceRegistryLoader.clock = now::get;
    PlatformInstanceRegistry registry = PlatformInstanceRegistryLoader.load(config());
    assertEquals("pg_core", registry.lookup(PG, "postgres").get().instance());

    // Before the snapshot is due nothing is fetched again.
    now.addAndGet(PlatformInstanceRegistryLoader.REFRESH_AFTER_MILLIS - 1);
    registry.lookup(PG, "postgres");
    assertEquals(1, requests.get());

    status = 500;
    now.addAndGet(1);
    registry.lookup(PG, "postgres");
    awaitRequests(2);

    assertEquals("pg_core", registry.lookup(PG, "postgres").get().instance());
  }

  @Test
  void aRefreshAnswered404KeepsTheLoadedSnapshot() throws InterruptedException {
    AtomicLong now = new AtomicLong(1_000);
    PlatformInstanceRegistryLoader.clock = now::get;
    PlatformInstanceRegistry registry = PlatformInstanceRegistryLoader.load(config());
    assertEquals("pg_core", registry.lookup(PG, "postgres").get().instance());

    status = 404;
    now.addAndGet(PlatformInstanceRegistryLoader.REFRESH_AFTER_MILLIS);
    registry.lookup(PG, "postgres");
    awaitRequests(2);
    assertEquals("pg_core", registry.lookup(PG, "postgres").get().instance());

    // Retried soon, as after a server error, rather than after the full refresh interval.
    status = 200;
    now.addAndGet(PlatformInstanceRegistryLoader.RETRY_AFTER_MILLIS);
    registry.lookup(PG, "postgres");
    awaitRequests(3);
  }

  @Test
  void aRefreshRefusedWith401DropsTheSnapshot() throws InterruptedException {
    assertARefusedRefreshDropsTheSnapshot(401);
  }

  @Test
  void aRefreshRefusedWith403DropsTheSnapshot() throws InterruptedException {
    assertARefusedRefreshDropsTheSnapshot(403);
  }

  private void assertARefusedRefreshDropsTheSnapshot(int refusal) throws InterruptedException {
    AtomicLong now = new AtomicLong(1_000);
    PlatformInstanceRegistryLoader.clock = now::get;
    PlatformInstanceRegistry registry = PlatformInstanceRegistryLoader.load(config());
    assertEquals("pg_core", registry.lookup(PG, "postgres").get().instance());

    status = refusal;
    now.addAndGet(PlatformInstanceRegistryLoader.REFRESH_AFTER_MILLIS);
    assertTrue(awaitNoInstance(registry), "the refused refresh should drop the snapshot");
    assertEquals(2, requests.get());

    // Once access is back, the snapshot is fetched whole, not revalidated with the old ETag.
    status = 200;
    now.addAndGet(PlatformInstanceRegistryLoader.RETRY_AFTER_MILLIS);
    assertEquals("pg_core", awaitInstance(registry));
    assertNull(ifNoneMatch.get());
  }

  @Test
  void aRefusalThatPersistsIsWarnedOnceUntilAccessReturns() throws Exception {
    List<String> warnings = new ArrayList<>();
    // The job's classpath decides which logging backend SLF4J binds to, so the warning is
    // captured where the loader emits it rather than through a backend's appender.
    PlatformInstanceRegistryLoader.refusalWarnings = warnings::add;
    AtomicLong now = new AtomicLong(1_000);
    PlatformInstanceRegistryLoader.clock = now::get;
    PlatformInstanceRegistry registry = PlatformInstanceRegistryLoader.load(config());

    status = 403;
    for (int retry = 0; retry < 3; retry++) {
      now.addAndGet(PlatformInstanceRegistryLoader.REFRESH_AFTER_MILLIS);
      registry.lookup(PG, "postgres");
      awaitRequests(retry + 2);
      PlatformInstanceRegistryLoader.awaitRefresherForTesting();
    }
    assertEquals(1, warnings.size());

    // Access comes back and is lost again: that is news, so it is warned again.
    status = 200;
    now.addAndGet(PlatformInstanceRegistryLoader.RETRY_AFTER_MILLIS);
    assertEquals("pg_core", awaitInstance(registry));
    PlatformInstanceRegistryLoader.awaitRefresherForTesting();
    status = 403;
    now.addAndGet(PlatformInstanceRegistryLoader.REFRESH_AFTER_MILLIS);
    assertTrue(awaitNoInstance(registry));
    PlatformInstanceRegistryLoader.awaitRefresherForTesting();
    assertEquals(2, warnings.size());
  }

  @Test
  void a404After401IsRetriedSoon() throws Exception {
    assertA404AfterARefusalIsRetriedSoon(401);
  }

  @Test
  void a404After403IsRetriedSoon() throws Exception {
    assertA404AfterARefusalIsRetriedSoon(403);
  }

  private void assertA404AfterARefusalIsRetriedSoon(int refusal) throws Exception {
    AtomicLong now = new AtomicLong(1_000);
    PlatformInstanceRegistryLoader.clock = now::get;
    PlatformInstanceRegistry registry = PlatformInstanceRegistryLoader.load(config());

    status = refusal;
    now.addAndGet(PlatformInstanceRegistryLoader.REFRESH_AFTER_MILLIS);
    assertTrue(awaitNoInstance(registry));
    // The refused refresh publishes before it finishes; a lookup in between starts none.
    PlatformInstanceRegistryLoader.awaitRefresherForTesting();

    // The server has served a snapshot, so this 404 is transient, not a missing registry.
    status = 404;
    now.addAndGet(PlatformInstanceRegistryLoader.RETRY_AFTER_MILLIS);
    registry.lookup(PG, "postgres");
    awaitRequests(3);
    PlatformInstanceRegistryLoader.awaitRefresherForTesting();

    status = 200;
    now.addAndGet(PlatformInstanceRegistryLoader.RETRY_AFTER_MILLIS);
    assertEquals("pg_core", awaitInstance(registry));
    assertEquals(4, requests.get());
  }

  @Test
  void anUnchangedSnapshotIsRevalidatedWithItsEtag() throws InterruptedException {
    AtomicLong now = new AtomicLong(1_000);
    PlatformInstanceRegistryLoader.clock = now::get;
    PlatformInstanceRegistry registry = PlatformInstanceRegistryLoader.load(config());
    assertNull(ifNoneMatch.get());

    now.addAndGet(PlatformInstanceRegistryLoader.REFRESH_AFTER_MILLIS);
    registry.lookup(PG, "postgres");
    awaitRequests(2);

    assertEquals(ETAG, ifNoneMatch.get());
    assertEquals(1, notModified.get());
    assertEquals("pg_core", registry.lookup(PG, "postgres").get().instance());
  }

  @Test
  void theLoadersHttpClientDoesNotKeepTheJvmAlive() {
    PlatformInstanceRegistryLoader.load(config());

    var httpThreads =
        Thread.getAllStackTraces().keySet().stream()
            .filter(thread -> thread.getName().startsWith("httpclient-"))
            .toList();
    assertTrue(!httpThreads.isEmpty());
    assertTrue(httpThreads.stream().allMatch(Thread::isDaemon), httpThreads::toString);
  }

  private String awaitInstance(PlatformInstanceRegistry registry) throws InterruptedException {
    for (int i = 0; i < 200; i++) {
      var claim = registry.lookup(PG, "postgres");
      if (claim.isPresent()) {
        return claim.get().instance();
      }
      Thread.sleep(10);
    }
    return null;
  }

  /** Looks the connection up until it stops resolving; a lookup also starts a due refresh. */
  private boolean awaitNoInstance(PlatformInstanceRegistry registry) throws InterruptedException {
    for (int i = 0; i < 200; i++) {
      if (registry.lookup(PG, "postgres").isEmpty()) {
        return true;
      }
      Thread.sleep(10);
    }
    return false;
  }

  private void awaitRequests(int expected) throws InterruptedException {
    for (int i = 0; i < 200 && requests.get() < expected; i++) {
      Thread.sleep(10);
    }
    // Let the refresh store its result before the caller reads it.
    Thread.sleep(50);
    assertEquals(expected, requests.get());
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

    PlatformInstanceRegistry registry = on.getOpenLineageConf().getPlatformInstanceRegistry();
    assertNotNull(registry);
    assertEquals("pg_core", registry.lookup(PG, "postgres").get().instance());
    assertNull(off.getOpenLineageConf().getPlatformInstanceRegistry());
  }
}
