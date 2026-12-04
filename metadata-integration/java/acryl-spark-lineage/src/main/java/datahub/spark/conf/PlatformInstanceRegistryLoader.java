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
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import lombok.extern.slf4j.Slf4j;

/**
 * Fetches DataHub's platform instance registry snapshot once per JVM and server. Fails open: when
 * the snapshot cannot be read the job emits the URNs it emits without the registry.
 */
@Slf4j
public final class PlatformInstanceRegistryLoader {

  static final String SNAPSHOT_PATH = "/openapi/v3/platform-instances/snapshot";
  private static final int TIMEOUT_MILLIS = 10_000;

  // loadDatahubConfig runs on every application start in the JVM; one fetch serves them all.
  private static final Map<String, PlatformInstanceRegistry> LOADED = new ConcurrentHashMap<>();
  private static final PlatformInstanceRegistry EMPTY = (platform, connectionId) -> null;

  private PlatformInstanceRegistryLoader() {}

  public static PlatformInstanceRegistry load(RestEmitterConfig config) {
    return LOADED.computeIfAbsent(config.getServer(), server -> fetch(config));
  }

  private static PlatformInstanceRegistry fetch(RestEmitterConfig config) {
    String url = stripTrailingSlash(config.getServer()) + SNAPSHOT_PATH;
    try {
      HttpURLConnection connection = (HttpURLConnection) new URL(url).openConnection();
      connection.setConnectTimeout(TIMEOUT_MILLIS);
      connection.setReadTimeout(TIMEOUT_MILLIS);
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
        log.info("DataHub at {} does not serve the platform instance registry", config.getServer());
        return EMPTY;
      }
      if (status != HttpURLConnection.HTTP_OK) {
        log.warn(
            "Could not load the platform instance registry (HTTP {}); continuing without it",
            status);
        return EMPTY;
      }
      try (InputStream body = connection.getInputStream()) {
        SnapshotPlatformInstanceRegistry registry =
            SnapshotPlatformInstanceRegistry.fromJson(
                new String(body.readAllBytes(), StandardCharsets.UTF_8));
        log.info("Loaded {} platform instance registry claims", registry.size());
        return registry;
      }
    } catch (IOException | RuntimeException | GeneralSecurityException e) {
      log.warn(
          "Could not load the platform instance registry; continuing without it: {}", e.toString());
      return EMPTY;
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
  }
}
