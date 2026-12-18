package io.datahubproject.openlineage.registry;

import com.linkedin.common.FabricTypeNames;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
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

  /** The instance and env to build the dataset URN with. */
  public record Result(@Nullable String platformInstance, @Nonnull String env) {}

  // Bounded so a long-running GMS does not grow it without limit; past the bound drift is only
  // logged at debug.
  // Keyed by connection id, configured and claimed instance, so one drifting server is reported
  // once however many datasets reach it.
  private static final Set<String> REPORTED_DRIFT = ConcurrentHashMap.newKeySet();
  private static final int MAX_REPORTED_DRIFT = 1000;
  // Connection ids already reported as conflicted, bounded the same way.
  private static final Set<String> REPORTED_CONFLICTS = ConcurrentHashMap.newKeySet();
  // Connection ids already reported as resolving through a disputed claim, bounded the same way.
  private static final Set<String> REPORTED_DISPUTED = ConcurrentHashMap.newKeySet();

  private PlatformInstanceResolution() {}

  @Nonnull
  public static Result resolve(
      @Nonnull PlatformInstanceRegistry registry,
      @Nonnull String connectionKey,
      @Nullable String platform,
      @Nullable String configuredInstance,
      @Nonnull ResolvedEnv env,
      @Nonnull String label) {
    // A configured instance is used whatever the registry says, so a conflict is no reason to warn.
    Optional<Found> found =
        lookup(registry, connectionKey, platform, label, configuredInstance == null);
    if (found.isEmpty()) {
      return new Result(configuredInstance, env.value());
    }
    PlatformInstanceRegistry.Claim claim = found.get().claim();
    if (configuredInstance != null) {
      if (!configuredInstance.equals(claim.instance())) {
        reportDrift(found.get().keyId(), label, configuredInstance, claim.instance());
      }
      return new Result(configuredInstance, env.value());
    }
    reportDisputed(claim.disputed(), found.get().keyId(), label);
    String resolvedEnv = env.explicit() ? env.value() : claimEnv(claim, env.value());
    return new Result(claim.instance(), resolvedEnv);
  }

  private record Found(String keyId, PlatformInstanceRegistry.Claim claim) {}

  private static Optional<Found> lookup(
      PlatformInstanceRegistry registry,
      String namespace,
      String platform,
      String label,
      boolean reportMiss) {
    try {
      ConnectionKeys.ConnectionKey key = ConnectionKeys.connectionKey(namespace, platform);
      // A claim covers datasets on its own platform. A postgresql:// or jdbc: namespace keeps that
      // scheme as its URN platform, so a postgres claim's instance would move the URN without
      // making it meet the tables the postgres source ingested.
      if (key == null || (platform != null && !key.platform().equalsIgnoreCase(platform))) {
        return Optional.empty();
      }
      PlatformInstanceRegistry.Claim claim = registry.get(key.platform(), key.id());
      if (claim == null && reportMiss) {
        reportConflict(registry.conflict(key.platform(), key.id()), key.id(), label);
      }
      return Optional.ofNullable(claim).map(c -> new Found(key.id(), c));
    } catch (RuntimeException | LinkageError e) {
      // The registry only ever adds an instance; failing to read it must not fail the dataset. A
      // LinkageError too: a broken agent jar must cost lookups, not every dataset URN.
      log.warn(
          "Platform instance registry lookup failed for {}: {}",
          label,
          e.getClass().getSimpleName());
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
  private static void reportConflict(@Nullable String conflict, String keyId, String label) {
    if (conflict == null) {
      return;
    }
    if (REPORTED_CONFLICTS.size() < MAX_REPORTED_DRIFT && REPORTED_CONFLICTS.add(keyId)) {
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
  private static void reportDisputed(@Nullable String disputed, String keyId, String label) {
    if (disputed == null) {
      return;
    }
    if (REPORTED_DISPUTED.size() < MAX_REPORTED_DRIFT && REPORTED_DISPUTED.add(keyId)) {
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
  private static void reportDrift(String keyId, String label, String configured, String claimed) {
    String message =
        String.format(
            "%s: configured platform instance '%s', registry claim '%s'",
            label, configured, claimed);
    String reported = keyId + "|" + configured + "|" + claimed;
    if (REPORTED_DRIFT.size() < MAX_REPORTED_DRIFT && REPORTED_DRIFT.add(reported)) {
      log.warn("Platform instance drift (config wins) {}", message);
    } else {
      log.debug("Platform instance drift (config wins) {}", message);
    }
  }
}
