package datahub.spark.conf;

import com.linkedin.metadata.connectionregistry.ConnectionKeys.ConnectionKey;
import datahub.client.rest.RestEmitter;
import datahub.client.rest.RestEmitterConfig;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry;
import io.datahubproject.openlineage.registry.SnapshotPlatformInstanceRegistry;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Keeps DataHub's platform instance registry snapshot per JVM, server and credential. Fails open:
 * when the snapshot cannot be read the job emits the URNs it emits without the registry.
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
  // A snapshot entry is about 150 bytes, so this holds hundreds of thousands of claims while
  // keeping a broken server or proxy from filling the driver's heap.
  static final long MAX_SNAPSHOT_BYTES = 64L * 1024 * 1024;

  // A few credentials per JVM at most; a cluster that brings a new token with every job would
  // otherwise keep an entry and an HTTP client per token for the life of the JVM.
  static final int MAX_ENTRIES = 8;
  // Guarded by itself. Access-ordered on load(), so the entry loaded longest ago is evicted
  // first; an application keeps using its entry after eviction through the view it holds.
  private static final Map<String, Entry> LOADED = new LinkedHashMap<>(16, 0.75f, true);
  private static final PlatformInstanceRegistry EMPTY = (platform, connectionId) -> null;
  // Exception messages can carry the server URL, which may hold credentials.
  private static final Pattern URL = Pattern.compile("[a-zA-Z][a-zA-Z0-9+.-]*://\\S+");
  private static final ExecutorService REFRESHER =
      Executors.newSingleThreadExecutor(
          runnable -> {
            Thread thread = new Thread(runnable, "datahub-platform-instance-registry-refresh");
            thread.setDaemon(true);
            return thread;
          });

  static volatile LongSupplier clock = System::currentTimeMillis;
  static volatile Function<RestEmitterConfig, RestEmitter> emitterFactory = RestEmitter::new;
  static volatile Consumer<String> refusalWarnings = message -> log.warn(message);

  private PlatformInstanceRegistryLoader() {}

  /**
   * A registry for this server and credential, shared by every application in the JVM that reads it
   * with the same token, headers and TLS verification setting. The snapshot holds only the claims
   * its caller may read, so applications with different credentials each get their own, and an
   * application that verifies TLS never shares a client that does not.
   */
  public static PlatformInstanceRegistry load(RestEmitterConfig config) {
    return load(config, REFRESH_AFTER_MILLIS);
  }

  /**
   * As {@link #load(RestEmitterConfig)}, refreshing the snapshot every {@code refreshAfterMillis}.
   * Applications that share a client refresh at the shortest interval any of them asked for.
   */
  public static PlatformInstanceRegistry load(RestEmitterConfig config, long refreshAfterMillis) {
    String key = cacheKey(config);
    Entry entry;
    List<Entry> evicted = new ArrayList<>();
    // The map only creates the entry; the fetch runs outside its lock, so a slow server does not
    // block lookups of other servers.
    synchronized (LOADED) {
      entry = LOADED.computeIfAbsent(key, k -> new Entry(config));
      Iterator<Entry> oldest = LOADED.values().iterator();
      while (LOADED.size() > MAX_ENTRIES && oldest.hasNext()) {
        Entry candidate = oldest.next();
        if (candidate != entry) {
          oldest.remove();
          evicted.add(candidate);
        }
      }
    }
    // Closed on the refresh thread: an evicted entry may be mid-fetch, and this application's
    // start should not wait for it.
    for (Entry old : evicted) {
      try {
        REFRESHER.execute(old::evict);
      } catch (RuntimeException e) {
        log.debug("Could not schedule closing an evicted registry client: {}", redact(e));
      }
    }
    entry.requestRefresh(refreshAfterMillis);
    entry.ensureLoaded();
    return entry.view;
  }

  /**
   * The job's settings with a fresh HTTP client builder. RestEmitter configures the builder it is
   * given in place (retries, timeouts, connection pool), so reusing the job's would change the job
   * emitter's client.
   */
  static RestEmitterConfig ownClientConfig(RestEmitterConfig config) {
    return RestEmitterConfig.builder()
        .server(config.getServer())
        .timeoutSec(config.getTimeoutSec())
        .disableSslVerification(config.isDisableSslVerification())
        .disableChunkedEncoding(config.isDisableChunkedEncoding())
        .maxRetries(config.getMaxRetries())
        .retryIntervalSec(config.getRetryIntervalSec())
        .token(config.getToken())
        .extraHeaders(config.getExtraHeaders())
        .clientVersion(config.getClientVersion())
        .eventFormatter(config.getEventFormatter())
        .asyncIngest(config.getAsyncIngest())
        .build();
  }

  /**
   * The server plus a hash of everything that decides what the fetch may read and how it connects,
   * so the raw token is never held in a key. The Spark agent sets no custom HTTP client builder;
   * one could not be compared, so it is not part of the key.
   */
  private static String cacheKey(RestEmitterConfig config) {
    MessageDigest digest;
    try {
      digest = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
    // A marker byte before the token, so no token reads the same as having none.
    String token = config.getToken();
    digest.update(
        token == null
            ? "\0".getBytes(StandardCharsets.UTF_8)
            : ("\1" + token).getBytes(StandardCharsets.UTF_8));
    digest.update(
        (config.isDisableSslVerification() ? "\0tls-unverified" : "\0tls-verified")
            .getBytes(StandardCharsets.UTF_8));
    new TreeMap<>(config.getExtraHeaders())
        .forEach(
            (name, value) ->
                digest.update(("\0" + name + "\0" + value).getBytes(StandardCharsets.UTF_8)));
    return config.getServer() + '\0' + HexFormat.of().formatHex(digest.digest());
  }

  private static String redact(Throwable e) {
    Throwable cause = e instanceof ExecutionException && e.getCause() != null ? e.getCause() : e;
    return URL.matcher(cause.toString()).replaceAll("<url>");
  }

  private static final class Entry {
    private final RestEmitterConfig config;
    private final AtomicBoolean refreshing = new AtomicBoolean();
    // Forwards every question to the current snapshot: one left to the interface's default would
    // drop what the snapshot knows, such as why a connection does not resolve or that it may have
    // claims this token cannot read. A lookup of a server list is forwarded whole, so a refresh
    // halfway cannot answer it from two snapshots.
    final PlatformInstanceRegistry view =
        new PlatformInstanceRegistry() {
          @Override
          public Claim get(@Nonnull String platform, @Nonnull String connectionId) {
            return current().get(platform, connectionId);
          }

          @Override
          public String conflict(@Nonnull String platform, @Nonnull String connectionId) {
            return current().conflict(platform, connectionId);
          }

          @Override
          public boolean isKnown(@Nonnull String platform, @Nonnull String connectionId) {
            return current().isKnown(platform, connectionId);
          }

          @Override
          public Claim claimFor(@Nonnull ConnectionKey key) {
            return current().claimFor(key);
          }

          @Override
          public String conflictFor(@Nonnull ConnectionKey key) {
            return current().conflictFor(key);
          }
        };
    // Closed when the entry is evicted; its HTTP client runs on daemon threads, so it does not
    // keep a finished driver alive. An application can still hold an evicted entry's view, so a
    // refresh after eviction fetches with a client it closes at once: no map entry is left to
    // close it later.
    private RestEmitter emitter;
    private boolean evicted;
    // Whether this server has served a snapshot, which tells a transient 404 from a server that
    // has no registry.
    private boolean servedSnapshot;
    private boolean refused;
    private volatile PlatformInstanceRegistry registry;
    private volatile String etag;
    private volatile long expiresAt;
    // Zero until the first application asks for an interval.
    private volatile long refreshAfterMillis;

    Entry(RestEmitterConfig config) {
      this.config = config;
    }

    /**
     * Applications sharing this snapshot get the shortest interval any of them asked for. A shorter
     * one also brings the pending refresh forward, rather than waiting out the longer interval.
     */
    synchronized void requestRefresh(long requested) {
      long interval = Math.max(RETRY_AFTER_MILLIS, requested);
      if (refreshAfterMillis == 0 || interval < refreshAfterMillis) {
        refreshAfterMillis = interval;
        if (registry != null) {
          expiresAt = Math.min(expiresAt, clock.getAsLong() + interval);
        }
      }
    }

    // Applications starting together wait for one fetch rather than each making their own. An
    // expired snapshot is fetched again here, because a lookup would answer from it while it
    // refreshes. Checked before locking too, so an application that finds a current snapshot does
    // not wait.
    void ensureLoaded() {
      if (!isCurrent()) {
        refreshIfExpired();
      }
    }

    // Checked again under the lock: another application may have fetched while this one waited for
    // the lock or for the refresh thread.
    private synchronized void refreshIfExpired() {
      if (!isCurrent()) {
        refresh();
      }
    }

    private boolean isCurrent() {
      return registry != null && clock.getAsLong() < expiresAt;
    }

    PlatformInstanceRegistry current() {
      if (clock.getAsLong() >= expiresAt && refreshing.compareAndSet(false, true)) {
        try {
          REFRESHER.execute(
              () -> {
                try {
                  refreshIfExpired();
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

    synchronized void evict() {
      evicted = true;
      closeEmitter();
    }

    private synchronized void closeEmitter() {
      if (emitter != null) {
        try {
          emitter.close();
        } catch (IOException | RuntimeException e) {
          log.debug("Could not close the platform instance registry client: {}", redact(e));
        }
        emitter = null;
      }
    }

    private synchronized void refresh() {
      Fetched fetched = new Fetched(null, Outcome.FAILED);
      try {
        fetched = fetch();
      } finally {
        if (evicted) {
          closeEmitter();
        }
        // In a finally so that an Error the fetch did not catch still schedules a retry instead of
        // one on every lookup. The deadline is written before the registry is published, so
        // whoever sees the result of this refresh also sees when the next one is due.
        expiresAt = clock.getAsLong() + validForMillis(fetched.outcome());
        if (fetched.registry() != null) {
          registry = fetched.registry();
        } else if (registry == null) {
          registry = EMPTY;
        }
      }
    }

    private enum Outcome {
      ANSWERED,
      FAILED,
      INTERRUPTED
    }

    /** What one fetch produced: the registry to publish, or null to keep the current one. */
    private record Fetched(PlatformInstanceRegistry registry, Outcome outcome) {}

    private long validForMillis(Outcome outcome) {
      return switch (outcome) {
        case ANSWERED -> refreshAfterMillis;
        case FAILED -> RETRY_AFTER_MILLIS;
        // The application was cancelled, which says nothing about the server: the next one to
        // start fetches at once instead of going without the registry until a retry is due.
        case INTERRUPTED -> 0;
      };
    }

    /**
     * Fetches the snapshot. A timeout, server error or 404 keeps the last good snapshot, because a
     * claim does not stop being true when GMS is briefly unreachable; a 401 or 403 drops it. Every
     * Error is caught too, so a missing class on the job's classpath or a snapshot too large or
     * deep to read fails open instead of stopping the listener and the job's lineage with it.
     */
    private Fetched fetch() {
      RestEmitter.ConditionalGetResponse response;
      try {
        if (emitter == null) {
          emitter = emitterFactory.apply(ownClientConfig(config));
        }
        response =
            emitter.conditionalGet(SNAPSHOT_PATH, etag, FETCH_TIMEOUT_MILLIS, MAX_SNAPSHOT_BYTES);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return new Fetched(null, Outcome.INTERRUPTED);
      } catch (ExecutionException | TimeoutException | RuntimeException | Error e) {
        // An interrupt while the request is being sent reaches here wrapped by the HTTP client,
        // in a type it shares with socket timeouts; only the thread's flag tells them apart.
        if (Thread.currentThread().isInterrupted()) {
          return new Fetched(null, Outcome.INTERRUPTED);
        }
        log.warn(
            "Could not load the platform instance registry; continuing without it: {}", redact(e));
        return new Fetched(null, Outcome.FAILED);
      }
      switch (response.status()) {
        case 200:
          try {
            SnapshotPlatformInstanceRegistry loaded =
                SnapshotPlatformInstanceRegistry.fromJson(response.body());
            etag = response.etag();
            servedSnapshot = true;
            refused = false;
            log.info("Loaded {} platform instance registry claims", loaded.size());
            return new Fetched(loaded, Outcome.ANSWERED);
          } catch (RuntimeException | Error e) {
            log.warn(
                "Could not read the platform instance registry; continuing without it: {}",
                redact(e));
            return new Fetched(null, Outcome.FAILED);
          }
        case 304:
          return new Fetched(null, Outcome.ANSWERED);
        case 404:
          if (servedSnapshot) {
            // The server served a snapshot before, so this is more likely a transient routing
            // error than a downgrade: keep the snapshot and retry soon, as for a 5xx.
            log.warn(
                "The platform instance registry was not found (HTTP 404); keeping the last"
                    + " snapshot");
            return new Fetched(null, Outcome.FAILED);
          }
          // An older server: nothing to retry soon, so it is kept like a loaded snapshot.
          log.info("DataHub does not serve the platform instance registry");
          etag = null;
          return new Fetched(EMPTY, Outcome.ANSWERED);
        case 401:
        case 403:
          // A definite refusal: the token lost access, so claims it may no longer read stop
          // resolving. Retried soon, in case access is restored. It says nothing about whether
          // the server has the registry, so a 404 after it is still a transient error.
          // Retried every minute; a refusal that persists is warned once, not on every retry.
          if (!refused) {
            refusalWarnings.accept(
                "DataHub refused the platform instance registry (HTTP "
                    + response.status()
                    + "); continuing without it until access is restored");
          }
          refused = true;
          etag = null;
          return new Fetched(EMPTY, Outcome.FAILED);
        default:
          log.warn(
              "Could not load the platform instance registry (HTTP {}); continuing without it",
              response.status());
          return new Fetched(null, Outcome.FAILED);
      }
    }
  }

  /** Waits until every refresh and close queued so far has run. */
  static void awaitRefresherForTesting() throws Exception {
    REFRESHER.submit(() -> {}).get(10, TimeUnit.SECONDS);
  }

  static void clearForTesting() {
    synchronized (LOADED) {
      LOADED.clear();
    }
    clock = System::currentTimeMillis;
    emitterFactory = RestEmitter::new;
    refusalWarnings = message -> log.warn(message);
  }
}
