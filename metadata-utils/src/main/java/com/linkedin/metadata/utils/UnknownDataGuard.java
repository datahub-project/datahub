package com.linkedin.metadata.utils;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.TemplateOutputCastException;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RegistryFit;
import com.linkedin.metadata.models.registry.RegistryKnowledge;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import java.net.URISyntaxException;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Skips data this version's entity registry doesn't know, the same way at every site: rows, events,
 * requests and references naming entity types or aspects written by a newer version (read after a
 * zero-downtime upgrade rollback). Classification is {@link RegistryKnowledge}; this adds the
 * reporting.
 *
 * <p>Each site holds one guard and admits through the installed handling, which decides from the
 * tolerance flags whether unknown data is skipped at all:
 *
 * <pre>{@code
 * private static final UnknownDataGuard GUARD = UnknownDataGuard.forSite(MyConsumer.class, "MCL");
 * ...
 * if (!handling().admit(GUARD, registry, opContext.getMetricUtils(), entityType, aspectName, urn)) {
 *   continue;
 * }
 * }</pre>
 *
 * <p>Every skip is counted in {@link #SKIPPED_METRIC} when the caller has metrics: once in the
 * legacy per-site counter, and once in a counter of the same name tagged with {@link #SITE_TAG} and
 * {@link #REASON_TAG}. After a rollback a skip can happen for every event in a backlog or every row
 * read, so the WARN is logged at most once per minute per site, kind of data and key, with the
 * number of skips since the last report. Keys come from data, so the windows are kept in a bounded
 * cache that forgets idle keys. Malformed input is admitted, so existing validation still reports
 * it as an error.
 */
public final class UnknownDataGuard {

  public static final String SKIPPED_METRIC = "unknown_to_registry_skipped";
  public static final String KEPT_METRIC = "unknown_references_kept";

  /** The site's simple class name, on the tagged {@link #SKIPPED_METRIC} counter. */
  public static final String SITE_TAG = "site";

  /**
   * Why data was skipped, on the tagged {@link #SKIPPED_METRIC} counter: {@link #REASON_RETIRED} or
   * {@link #REASON_UNKNOWN}.
   */
  public static final String REASON_TAG = "reason";

  /** A name the entity registry retired, whose data the cleanup step deletes. */
  public static final String REASON_RETIRED = "retired";

  /** Every other skip: data this version doesn't know or can't represent, e.g. after a rollback. */
  public static final String REASON_UNKNOWN = "unknown";

  private static final long LOG_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);

  // Shared by every guard in the process. Keys come from data (entity type / aspect names), so the
  // cache is bounded and drops windows nobody has hit for a while.
  private static final Cache<String, Window> WINDOWS =
      CacheBuilder.newBuilder().maximumSize(10_000).expireAfterAccess(10, TimeUnit.MINUTES).build();

  private final Class<?> site;
  private final String what;
  private final Logger log;
  private final LongSupplier nanoClock;

  private UnknownDataGuard(
      @Nonnull final Class<?> site,
      @Nonnull final String what,
      @Nonnull final Logger log,
      @Nonnull final LongSupplier nanoClock) {
    this.site = site;
    this.what = what;
    this.log = log;
    this.nanoClock = nanoClock;
  }

  /**
   * @param site the class doing the skipping; names the metric and the logger
   * @param what what is skipped, for the log line (e.g. "MCL", "CDC row", "search hit")
   */
  @Nonnull
  public static UnknownDataGuard forSite(@Nonnull final Class<?> site, @Nonnull final String what) {
    return new UnknownDataGuard(site, what, LoggerFactory.getLogger(site), System::nanoTime);
  }

  @VisibleForTesting
  static UnknownDataGuard forSite(
      @Nonnull final Class<?> site,
      @Nonnull final String what,
      @Nonnull final Logger log,
      @Nonnull final LongSupplier nanoClock) {
    return new UnknownDataGuard(site, what, log, nanoClock);
  }

  /**
   * True when data naming this entity type and (optional) aspect can be processed. Otherwise the
   * skip is counted and logged, and the caller drops the data.
   */
  public boolean admit(
      @Nonnull final EntityRegistry registry,
      @Nonnull final Optional<MetricUtils> metricUtils,
      @Nullable final String entityType,
      @Nullable final String aspectName,
      @Nullable final Object subject) {
    return admit(
        RegistryKnowledge.classify(registry, entityType, aspectName),
        metricUtils,
        entityType,
        aspectName,
        subject);
  }

  /**
   * As {@link #admit}, and also skips an event whose urn references an unknown entity type in its
   * key (e.g. a schema field or monitor of an entity type only a newer version has). Such a urn
   * fails key validation, which would otherwise fail the whole batch it arrives in. A nested type
   * counts only when {@code newerVersionType} accepts it (see {@link
   * RegistryKnowledge#referencesUnknownEntityType}).
   */
  public boolean admitEvent(
      @Nonnull final EntityRegistry registry,
      @Nonnull final Optional<MetricUtils> metricUtils,
      @Nullable final Urn urn,
      @Nullable final String entityType,
      @Nullable final String aspectName,
      @Nonnull final Predicate<String> newerVersionType) {
    if (!admit(registry, metricUtils, entityType, aspectName, urn)) {
      return false;
    }
    if (urn != null
        && RegistryKnowledge.referencesUnknownEntityType(registry, urn, newerVersionType)) {
      skippedBecause(
          metricUtils,
          entityType + "/key",
          "its urn key references an entity type not in the entity registry",
          urn);
      return false;
    }
    return true;
  }

  /**
   * As {@link #admitEvent}, for a urn string that may be null or unparseable. Such a string is
   * admitted, so validation still reports it.
   */
  public boolean admitUrn(
      @Nonnull final EntityRegistry registry,
      @Nonnull final Optional<MetricUtils> metricUtils,
      @Nullable final String urn,
      @Nullable final String aspectName,
      @Nonnull final Predicate<String> newerVersionType) {
    if (urn == null) {
      return true;
    }
    final Urn parsed;
    try {
      parsed = Urn.createFromString(urn);
    } catch (URISyntaxException | IllegalArgumentException e) {
      return true;
    }
    return admitEvent(
        registry, metricUtils, parsed, parsed.getEntityType(), aspectName, newerVersionType);
  }

  /**
   * The urn of an event, or null when its string can't be parsed. Pegasus parses urn fields when
   * they are read, so reading a malformed one throws; callers pass null to {@link #admitEvent} and
   * leave the malformed urn to the validation that reported it before tolerance.
   */
  @Nullable
  public static Urn urnOrNull(@Nonnull final Supplier<Urn> read) {
    try {
      return read.get();
    } catch (TemplateOutputCastException e) {
      return null;
    }
  }

  /**
   * Reports a skip the caller detected itself, e.g. an empty {@code findAspectSpec} where the spec
   * is needed anyway.
   */
  public void skipped(
      @Nonnull final Optional<MetricUtils> metricUtils,
      @Nullable final String entityType,
      @Nullable final String aspectName,
      @Nullable final Object subject) {
    report(
        metricUtils,
        SKIPPED_METRIC,
        1,
        REASON_UNKNOWN,
        "Skipping",
        entityType + "/" + aspectName,
        aspectName == null
            ? String.format("entity type '%s' is not in the entity registry", entityType)
            : String.format("'%s/%s' is not in the entity registry", entityType, aspectName),
        subject);
  }

  /** Reports a skip with a caller-specific reason, e.g. a reference GraphQL can't represent. */
  public void skippedBecause(
      @Nonnull final Optional<MetricUtils> metricUtils,
      @Nonnull final String key,
      @Nonnull final String reason,
      @Nullable final Object subject) {
    report(metricUtils, SKIPPED_METRIC, 1, REASON_UNKNOWN, "Skipping", key, reason, subject);
  }

  /**
   * Reports a skip of data naming an entity type or aspect the entity registry retired, tagged
   * {@link #REASON_RETIRED} so it can be told from data a newer version wrote.
   */
  public void skippedRetired(
      @Nonnull final Optional<MetricUtils> metricUtils,
      @Nonnull final String key,
      @Nonnull final String reason,
      @Nullable final Object subject) {
    report(metricUtils, SKIPPED_METRIC, 1, REASON_RETIRED, "Skipping", key, reason, subject);
  }

  /**
   * True when a hook may write to {@code target}, an entity named by the record it handles (e.g. an
   * entity an incident is raised on). False, after reporting the skip as {@link #skippedRetired},
   * when the entity registry retired the target's entity type, or one its key holds (e.g. a schema
   * field of a retired type): the cleanup step deletes that entity's data, and writing to it again
   * could bring the entity back. The caller skips that target and still handles the record's other
   * entities.
   *
   * <p>This checks only retired entity types, whatever the tolerance flags say.
   */
  public boolean admitTarget(
      @Nonnull final EntityRegistry registry,
      @Nonnull final Optional<MetricUtils> metricUtils,
      @Nonnull final Urn target) {
    // Hooks call this for every entity a record names; this returns at once when nothing retired
    // an entity type.
    if (!RetiredNameChecks.referencesRetiredEntityType(registry, target)) {
      return true;
    }
    final String entityType = target.getEntityType();
    if (RetiredNames.ofRegistry(registry).isRetired(entityType)) {
      skippedRetired(metricUtils, entityType, retiredEntityTypeReason(entityType), target);
    } else {
      skippedRetired(metricUtils, entityType + "/key", RETIRED_KEY_REASON, target);
    }
    return false;
  }

  /** The reason given for skipping a urn whose key holds an entity type the registry retired. */
  static final String RETIRED_KEY_REASON =
      "its urn key references an entity type that was retired from the entity registry";

  /** The reason given for skipping data of an entity type the entity registry retired. */
  @Nonnull
  static String retiredEntityTypeReason(@Nonnull final String entityType) {
    return String.format("entity type '%s' was retired from the entity registry", entityType);
  }

  /**
   * Reports stored references a write kept (e.g. to entity types only a newer version knows),
   * counted in {@link #KEPT_METRIC}.
   */
  public void kept(
      @Nonnull final Optional<MetricUtils> metricUtils,
      @Nonnull final String key,
      final int count,
      @Nonnull final String reason,
      @Nullable final Object subject) {
    report(metricUtils, KEPT_METRIC, count, null, "Keeping", key, reason, subject);
  }

  /**
   * Reports a stored value this version's schema doesn't accept (e.g. an enum symbol a newer
   * version added). The value is still served, so nothing is counted.
   */
  public void invalid(
      @Nonnull final String key, @Nonnull final String reason, @Nullable final Object subject) {
    report(Optional.empty(), null, 0, null, "Failed to validate", key, reason, subject);
  }

  private boolean admit(
      @Nonnull final RegistryFit fit,
      @Nonnull final Optional<MetricUtils> metricUtils,
      @Nullable final String entityType,
      @Nullable final String aspectName,
      @Nullable final Object subject) {
    if (!fit.isUnknown()) {
      return true;
    }
    skipped(
        metricUtils,
        entityType,
        fit == RegistryFit.UNKNOWN_ENTITY_TYPE ? null : aspectName,
        subject);
    return false;
  }

  /**
   * @param skipReason the {@link #REASON_TAG} of a skip; null for a report that isn't a skip
   */
  private void report(
      @Nonnull final Optional<MetricUtils> metricUtils,
      @Nullable final String metric,
      final int count,
      @Nullable final String skipReason,
      @Nonnull final String verb,
      @Nonnull final String key,
      @Nonnull final String reason,
      @Nullable final Object subject) {
    metricUtils.ifPresent(
        m -> {
          m.increment(site, metric, count);
          if (skipReason != null) {
            // The legacy counter is exported only through JMX, which drops tags. This one is
            // exported to Prometheus, where the reason tells retired names from unknown data.
            m.incrementMicrometer(
                SKIPPED_METRIC, count, SITE_TAG, site.getSimpleName(), REASON_TAG, skipReason);
          }
        });
    final long now = nanoClock.getAsLong();
    final long suppressed =
        WINDOWS
            .asMap()
            .computeIfAbsent(
                site.getName() + '|' + verb + '|' + what + '|' + key, k -> new Window(now))
            .tryAcquire(now);
    if (suppressed < 0) {
      return;
    }
    // Subjects and reasons can carry request or stored values; keep each skip on one log line.
    final String safeSubject = oneLine(String.valueOf(subject));
    final String safeReason = oneLine(reason);
    if (suppressed == 0) {
      log.warn(verb + " {} {}: {}", what, safeSubject, safeReason);
    } else {
      log.warn(
          verb + " {} {}: {} ({} more since the last report)",
          what,
          safeSubject,
          safeReason,
          suppressed);
    }
  }

  @Nonnull
  private static String oneLine(@Nonnull final String value) {
    return value.replace('\r', ' ').replace('\n', ' ');
  }

  @VisibleForTesting
  static void resetLogWindows() {
    WINDOWS.invalidateAll();
  }

  /** Allows one log per interval; counts the calls in between. */
  private static final class Window {
    private final AtomicLong nextLogNanos;
    private final AtomicLong suppressed = new AtomicLong();

    private Window(final long createdNanos) {
      // Due immediately, so the first skip of a key is always logged.
      this.nextLogNanos = new AtomicLong(createdNanos);
    }

    /** The skips to report if this call should log, otherwise -1. */
    private long tryAcquire(final long now) {
      final long next = nextLogNanos.get();
      // Subtraction keeps the comparison correct across nanoTime overflow.
      if (now - next >= 0 && nextLogNanos.compareAndSet(next, now + LOG_INTERVAL_NANOS)) {
        return suppressed.getAndSet(0);
      }
      suppressed.incrementAndGet();
      return -1;
    }
  }
}
