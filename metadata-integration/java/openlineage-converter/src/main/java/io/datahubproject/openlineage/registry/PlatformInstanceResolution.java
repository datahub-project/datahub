package io.datahubproject.openlineage.registry;

import com.linkedin.common.FabricTypeNames;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.WeakHashMap;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Applies DataHub's platform instance registry to one dataset, after the recipe's own config. The
 * config always wins: a claim only fills an instance the config leaves empty. The claim's env is
 * used only when the instance also comes from the claim and the config did not set an env; with a
 * configured instance the config's env (or its default) is kept, as in the Python resolver. A claim
 * that disagrees with a configured instance is reported as drift.
 */
@Slf4j
public final class PlatformInstanceResolution {

  /** An env, built-in or custom, and whether config set it rather than a default. */
  public record ResolvedEnv(@Nonnull String value, boolean explicit) {}

  /**
   * Where the instance came from, as the shared resolutionLadder vectors name it: the config (and a
   * claim agreed or there was none), the config over a disagreeing claim, a claim, a claim recipes
   * disagree on, no claim because recipes disagree, or nothing.
   */
  public enum Outcome {
    CONFIGURED,
    DRIFT,
    REGISTRY,
    REGISTRY_DISPUTED,
    CONFLICTED,
    MISS
  }

  /** The instance and env to build the dataset URN with. */
  public record Result(
      @Nullable String platformInstance, @Nonnull String env, @Nonnull Outcome outcome) {}

  // What each registry has warned about, so one connection is reported once an hour however many
  // datasets reach it. Kept per registry, so one job's registry does not silence another's in the
  // same JVM, and dropped with it. Keyed by what was said, so a claim that changes is reported
  // again; the hour lets a long-running GMS repeat what is still true.
  private static final Map<PlatformInstanceRegistry, ReportThrottle> REPORTED =
      Collections.synchronizedMap(new WeakHashMap<>());
  private static final long REPORT_AGAIN_AFTER_MILLIS = 3_600_000L;
  private static final int MAX_REPORTED = 3000;

  private PlatformInstanceResolution() {}

  @Nonnull
  public static Result resolve(
      @Nonnull PlatformInstanceRegistry registry,
      @Nonnull String connectionKey,
      @Nullable String platform,
      @Nullable String configuredInstance,
      @Nonnull ResolvedEnv env,
      @Nonnull String label) {
    // A configured instance is used whatever the registry says, so a conflict is no reason to ask.
    Optional<Found> found =
        lookup(registry, connectionKey, platform, label, configuredInstance == null);
    PlatformInstanceRegistry.Claim claim = found.map(Found::claim).orElse(null);
    if (configuredInstance != null) {
      if (claim != null && !configuredInstance.equals(claim.instance())) {
        reportDrift(registry, found.get().keyId(), label, configuredInstance, claim.instance());
        return new Result(configuredInstance, env.value(), Outcome.DRIFT);
      }
      return new Result(configuredInstance, env.value(), Outcome.CONFIGURED);
    }
    if (claim == null) {
      String conflict = found.map(Found::conflict).orElse(null);
      if (conflict != null) {
        reportConflict(registry, conflict, found.get().keyId(), label);
        return new Result(null, env.value(), Outcome.CONFLICTED);
      }
      return new Result(null, env.value(), Outcome.MISS);
    }
    reportDisputed(registry, claim.disputed(), found.get().keyId(), label);
    String resolvedEnv = env.explicit() ? env.value() : claimEnv(claim, env.value());
    return new Result(
        claim.instance(),
        resolvedEnv,
        claim.disputed() != null ? Outcome.REGISTRY_DISPUTED : Outcome.REGISTRY);
  }

  /** A connection's key, with its claim or, without one, why recipes keep it from resolving. */
  private record Found(
      String keyId, @Nullable PlatformInstanceRegistry.Claim claim, @Nullable String conflict) {}

  private static Optional<Found> lookup(
      PlatformInstanceRegistry registry,
      String namespace,
      String platform,
      String label,
      boolean askConflict) {
    try {
      ConnectionKeys.ConnectionKey key = ConnectionKeys.connectionKey(namespace, platform);
      // A claim covers datasets on its own platform. A postgresql:// or jdbc: namespace keeps that
      // scheme as its URN platform, so a postgres claim's instance would move the URN without
      // making it meet the tables the postgres source ingested.
      if (key == null || (platform != null && !key.platform().equalsIgnoreCase(platform))) {
        return Optional.empty();
      }
      PlatformInstanceRegistry.Claim claim = registry.get(key.platform(), key.id());
      String conflict =
          claim == null && askConflict ? registry.conflict(key.platform(), key.id()) : null;
      return Optional.of(new Found(key.id(), claim, conflict));
    } catch (RuntimeException | LinkageError e) {
      // The registry only ever adds an instance; failing to read it must not fail the dataset. A
      // LinkageError too: a broken agent jar must cost lookups, not every dataset URN.
      // Once per failure kind: while GMS's claim cache backs off, every dataset would fail alike.
      if (firstReport(registry, "lookup-failed|" + e.getClass().getName())) {
        log.warn(
            "Platform instance registry lookup failed for {}: {}; datasets are built without it"
                + " until it recovers",
            label,
            e.getClass().getSimpleName());
      } else {
        log.debug(
            "Platform instance registry lookup failed for {}: {}",
            label,
            e.getClass().getSimpleName());
      }
      return Optional.empty();
    }
  }

  /** The claimed env, built-in or custom, when it is well formed; otherwise {@code fallback}. */
  private static String claimEnv(PlatformInstanceRegistry.Claim claim, String fallback) {
    return claim.env() == null ? fallback : FabricTypeNames.canonical(claim.env()).orElse(fallback);
  }

  /**
   * Says why a connection did not resolve when recipes disagree on its instance, so whoever owns
   * this job's lineage can find the cause instead of seeing a plain miss.
   */
  private static void reportConflict(
      PlatformInstanceRegistry registry, String conflict, String keyId, String label) {
    if (firstReport(registry, "conflict|" + keyId + "|" + conflict)) {
      log.warn(
          "Platform instance not resolved for {}: {}. See"
              + " https://docs.datahub.com/docs/platform-instances/",
          label,
          conflict);
    } else {
      log.debug("Platform instance not resolved for {}: {}", label, conflict);
    }
  }

  /**
   * Says that a connection resolved through a claim recipes disagree on. It is not an error: the
   * claim keeps the instance it had so working lineage stays. Logged once per connection so the
   * owner of this job's lineage can see that the other recipe's tables may not match.
   */
  private static void reportDisputed(
      PlatformInstanceRegistry registry, @Nullable String disputed, String keyId, String label) {
    if (disputed == null) {
      return;
    }
    if (firstReport(registry, "disputed|" + keyId + "|" + disputed)) {
      log.info(
          "Platform instance for {} {}. See https://docs.datahub.com/docs/platform-instances/",
          label,
          disputed);
    } else {
      log.debug("Platform instance for {} {}", label, disputed);
    }
  }

  // Logs name the dataset, never the connection: a namespace parsed the wrong way could put
  // user info in the key, so nothing read from it is shown.
  private static void reportDrift(
      PlatformInstanceRegistry registry,
      String keyId,
      String label,
      String configured,
      String claimed) {
    String message =
        String.format(
            "%s: configured platform instance '%s', registry claim '%s'",
            label, configured, claimed);
    if (firstReport(registry, "drift|" + keyId + "|" + configured + "|" + claimed)) {
      log.warn("Platform instance drift (config wins) {}", message);
    } else {
      log.debug("Platform instance drift (config wins) {}", message);
    }
  }

  private static boolean firstReport(PlatformInstanceRegistry registry, String what) {
    return REPORTED
        .computeIfAbsent(
            registry.reportingScope(),
            r ->
                new ReportThrottle(
                    REPORT_AGAIN_AFTER_MILLIS, MAX_REPORTED, System::currentTimeMillis))
        .shouldReport(what);
  }
}
