package datahub.spark.conf;

import datahub.client.rest.RestEmitterConfig;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry;
import io.datahubproject.openlineage.registry.SnapshotPlatformInstanceRegistry;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.cert.X509Certificate;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import lombok.extern.slf4j.Slf4j;

/**
 * Keeps DataHub's platform instance registry snapshot per JVM and server. Fails open: when the
 * snapshot cannot be read the job emits the URNs it emits without the registry.
 *
 * <p>The first load of a server is synchronous, so an application's first events already resolve.
 * After that a snapshot older than {@link #REFRESH_AFTER_MILLIS} is replaced in the background
 * while lookups keep using it: on a long-lived cluster (Databricks, Livy, streaming) claims made
 * later still arrive, and one failed fetch at startup does not turn the registry off for good.
 */
@Slf4j
public final class PlatformInstanceRegistryLoader {

  static final String SNAPSHOT_PATH = "/openapi/v3/platform-instances/snapshot";
  // Short, because the first load delays application start.
  private static final int CONNECT_TIMEOUT_MILLIS = 3_000;
  private static final int READ_TIMEOUT_MILLIS = 5_000;
  static final long REFRESH_AFTER_MILLIS = 15 * 60_000L;
  // A failed fetch is retried sooner, but not on every lookup.
  static final long RETRY_AFTER_MILLIS = 60_000L;

  private static final Map<String, Entry> LOADED = new ConcurrentHashMap<>();
  private static final PlatformInstanceRegistry EMPTY = (platform, connectionId) -> null;
  private static final ExecutorService REFRESHER =
      Executors.newSingleThreadExecutor(
          runnable -> {
            Thread thread = new Thread(runnable, "datahub-platform-instance-registry-refresh");
            thread.setDaemon(true);
            return thread;
          });

  static volatile LongSupplier clock = System::currentTimeMillis;

  private PlatformInstanceRegistryLoader() {}

  /** A registry for this server, shared by every application in the JVM. */
  public static PlatformInstanceRegistry load(RestEmitterConfig config) {
    return LOADED.computeIfAbsent(config.getServer(), server -> new Entry(config)).view;
  }

  private static final class Entry {
    private final RestEmitterConfig config;
    private final AtomicBoolean refreshing = new AtomicBoolean();
    final PlatformInstanceRegistry view =
        (platform, connectionId) -> current().get(platform, connectionId);
    private volatile PlatformInstanceRegistry registry;
    private volatile long expiresAt;

    Entry(RestEmitterConfig config) {
      this.config = config;
      store(fetch(config));
    }

    PlatformInstanceRegistry current() {
      if (clock.getAsLong() >= expiresAt && refreshing.compareAndSet(false, true)) {
        try {
          REFRESHER.execute(
              () -> {
                try {
                  store(fetch(config));
                } finally {
                  refreshing.set(false);
                }
              });
        } catch (RuntimeException e) {
          refreshing.set(false);
        }
      }
      return registry;
    }

    private void store(Fetched fetched) {
      // A failed refresh keeps the last good snapshot: a claim does not stop being true because
      // GMS was briefly unreachable.
      if (fetched.registry() != null) {
        registry = fetched.registry();
      } else if (registry == null) {
        registry = EMPTY;
      }
      expiresAt =
          clock.getAsLong()
              + (fetched.registry() != null ? REFRESH_AFTER_MILLIS : RETRY_AFTER_MILLIS);
    }
  }

  /** A fetched snapshot, or a null registry when the fetch failed and should be retried. */
  private record Fetched(PlatformInstanceRegistry registry) {}

  private static Fetched fetch(RestEmitterConfig config) {
    String url = stripTrailingSlash(config.getServer()) + SNAPSHOT_PATH;
    try {
      HttpURLConnection connection = (HttpURLConnection) new URL(url).openConnection();
      connection.setConnectTimeout(CONNECT_TIMEOUT_MILLIS);
      connection.setReadTimeout(READ_TIMEOUT_MILLIS);
      connection.setRequestProperty("Accept", "application/json");
      config.getExtraHeaders().forEach(connection::setRequestProperty);
      if (config.getToken() != null) {
        connection.setRequestProperty("Authorization", "Bearer " + config.getToken());
      }
      if (config.isDisableSslVerification() && connection instanceof HttpsURLConnection https) {
        trustEverything(https);
      }
      int status = connection.getResponseCode();
      if (status == HttpURLConnection.HTTP_NOT_FOUND) {
        // An older server: nothing to retry soon, so it is kept like a loaded snapshot.
        log.info("DataHub at {} does not serve the platform instance registry", config.getServer());
        return new Fetched(EMPTY);
      }
      if (status != HttpURLConnection.HTTP_OK) {
        log.warn(
            "Could not load the platform instance registry (HTTP {}); continuing without it",
            status);
        return new Fetched(null);
      }
      try (InputStream body = connection.getInputStream()) {
        SnapshotPlatformInstanceRegistry registry =
            SnapshotPlatformInstanceRegistry.fromJson(
                new String(body.readAllBytes(), StandardCharsets.UTF_8));
        log.info("Loaded {} platform instance registry claims", registry.size());
        return new Fetched(registry);
      }
    } catch (IOException | RuntimeException | GeneralSecurityException e) {
      log.warn(
          "Could not load the platform instance registry; continuing without it: {}", e.toString());
      return new Fetched(null);
    }
  }

  private static String stripTrailingSlash(String server) {
    return server.endsWith("/") ? server.substring(0, server.length() - 1) : server;
  }

  // Only when the emitter itself was told to skip verification, so the snapshot reaches the
  // same server the lineage goes to.
  private static void trustEverything(HttpsURLConnection connection)
      throws GeneralSecurityException {
    TrustManager[] trustAll = {
      new X509TrustManager() {
        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType) {}

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType) {}

        @Override
        public X509Certificate[] getAcceptedIssuers() {
          return new X509Certificate[0];
        }
      }
    };
    SSLContext context = SSLContext.getInstance("TLS");
    context.init(null, trustAll, null);
    connection.setSSLSocketFactory(context.getSocketFactory());
    connection.setHostnameVerifier((host, session) -> true);
  }

  static void clearForTesting() {
    LOADED.clear();
    clock = System::currentTimeMillis;
  }
}
