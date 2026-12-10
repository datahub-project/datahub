package datahub.spark.conf;

import datahub.client.rest.RestEmitter;
import datahub.client.rest.RestEmitterConfig;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry;
import io.datahubproject.openlineage.registry.SnapshotPlatformInstanceRegistry;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.LongSupplier;
import lombok.extern.slf4j.Slf4j;

/**
 * Keeps DataHub's platform instance registry snapshot per JVM and server. Fails open: when the
 * snapshot cannot be read the job emits the URNs it emits without the registry.
 *
 * <p>The snapshot is fetched through a {@link RestEmitter} built from the job's emitter config, so
 * its TLS, proxy and header settings apply. The first load of a server is synchronous, so an
 * application's first events already resolve. After that a snapshot older than {@link
 * #REFRESH_AFTER_MILLIS} is revalidated in the background with {@code If-None-Match}, while lookups
 * keep using it: on a long-lived cluster (Databricks, Livy, streaming) claims made later still
 * arrive, an unchanged snapshot costs a 304, and one failed fetch at startup does not turn the
 * registry off for good.
 */
@Slf4j
public final class PlatformInstanceRegistryLoader {

  static final String SNAPSHOT_PATH = "/openapi/v3/platform-instances/snapshot";
  // Short, because the first load delays application start.
  static final long FETCH_TIMEOUT_MILLIS = 8_000L;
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
  static volatile Function<RestEmitterConfig, RestEmitter> emitterFactory = RestEmitter::new;

  private PlatformInstanceRegistryLoader() {}

  /** A registry for this server, shared by every application in the JVM. */
  public static PlatformInstanceRegistry load(RestEmitterConfig config) {
    // The map only creates the entry; the fetch runs outside its lock, so a slow server does not
    // block lookups of other servers.
    Entry entry = LOADED.computeIfAbsent(config.getServer(), server -> new Entry(config));
    entry.ensureLoaded();
    return entry.view;
  }

  private static final class Entry {
    private final RestEmitterConfig config;
    private final AtomicBoolean refreshing = new AtomicBoolean();
    final PlatformInstanceRegistry view =
        (platform, connectionId) -> current().get(platform, connectionId);
    // Kept for the life of the JVM and never closed: its HTTP client runs on daemon
    // threads, so it does not keep a finished driver alive.
    private RestEmitter emitter;
    private volatile PlatformInstanceRegistry registry;
    private volatile String etag;
    private volatile long expiresAt;

    Entry(RestEmitterConfig config) {
      this.config = config;
    }

    // Applications starting together wait for one fetch rather than each making their own. Checked
    // before locking too, so a later application does not wait behind a background refresh.
    void ensureLoaded() {
      if (registry != null) {
        return;
      }
      synchronized (this) {
        if (registry == null) {
          refresh();
        }
      }
    }

    PlatformInstanceRegistry current() {
      if (clock.getAsLong() >= expiresAt && refreshing.compareAndSet(false, true)) {
        try {
          REFRESHER.execute(
              () -> {
                try {
                  refresh();
                } finally {
                  refreshing.set(false);
                }
              });
        } catch (RuntimeException e) {
          refreshing.set(false);
        }
      }
      PlatformInstanceRegistry loaded = registry;
      return loaded != null ? loaded : EMPTY;
    }

    private synchronized void refresh() {
      Fetched fetched = fetch();
      // The deadline is written before the registry is published, so whoever sees the result of
      // this refresh also sees when the next one is due.
      expiresAt = clock.getAsLong() + (fetched.ok() ? REFRESH_AFTER_MILLIS : RETRY_AFTER_MILLIS);
      if (fetched.registry() != null) {
        registry = fetched.registry();
      } else if (registry == null) {
        registry = EMPTY;
      }
    }

    /**
     * What one fetch produced: the registry to publish, or null to keep the current one, and
     * whether it succeeded (false means retry soon).
     */
    private record Fetched(PlatformInstanceRegistry registry, boolean ok) {}

    /**
     * Fetches the snapshot. A timeout or server error keeps the last good snapshot, because a claim
     * does not stop being true when GMS is briefly unreachable; a 401 or 403 drops it.
     */
    private Fetched fetch() {
      RestEmitter.ConditionalGetResponse response;
      try {
        if (emitter == null) {
          emitter = emitterFactory.apply(config);
        }
        response = emitter.conditionalGet(SNAPSHOT_PATH, etag, FETCH_TIMEOUT_MILLIS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return new Fetched(null, false);
      } catch (ExecutionException | TimeoutException | RuntimeException e) {
        log.warn(
            "Could not load the platform instance registry; continuing without it: {}",
            e.toString());
        return new Fetched(null, false);
      }
      switch (response.status()) {
        case 200:
          try {
            SnapshotPlatformInstanceRegistry loaded =
                SnapshotPlatformInstanceRegistry.fromJson(response.body());
            etag = response.etag();
            log.info("Loaded {} platform instance registry claims", loaded.size());
            return new Fetched(loaded, true);
          } catch (RuntimeException e) {
            log.warn(
                "Could not read the platform instance registry; continuing without it: {}",
                e.toString());
            return new Fetched(null, false);
          }
        case 304:
          return new Fetched(null, true);
        case 404:
          // An older server: nothing to retry soon, so it is kept like a loaded snapshot.
          log.info(
              "DataHub at {} does not serve the platform instance registry", config.getServer());
          etag = null;
          return new Fetched(EMPTY, true);
        case 401:
        case 403:
          // A definite refusal: the token lost access, so claims it may no longer read stop
          // resolving. Retried soon, in case access is restored.
          log.warn(
              "DataHub refused the platform instance registry (HTTP {}); continuing without it",
              response.status());
          etag = null;
          return new Fetched(EMPTY, false);
        default:
          log.warn(
              "Could not load the platform instance registry (HTTP {}); continuing without it",
              response.status());
          return new Fetched(null, false);
      }
    }
  }

  static void clearForTesting() {
    LOADED.clear();
    clock = System::currentTimeMillis;
    emitterFactory = RestEmitter::new;
  }
}
