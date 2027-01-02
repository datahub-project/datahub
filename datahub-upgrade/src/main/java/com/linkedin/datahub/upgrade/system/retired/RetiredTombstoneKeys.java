package com.linkedin.datahub.upgrade.system.retired;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * A setting that lists tombstone keys (see {@link RetiredTombstone#key()}), comma-separated and
 * matched without regard to case, such as the pause list. Where the setting allows it, {@value
 * #ALL} names every tombstone.
 */
@Slf4j
public final class RetiredTombstoneKeys {

  static final String ALL = "all";

  private final String setting;
  private final Set<String> keys;
  private final boolean all;

  private RetiredTombstoneKeys(
      @Nonnull final String setting, @Nonnull final Set<String> keys, final boolean all) {
    this.setting = setting;
    this.keys = keys;
    this.all = all;
  }

  /**
   * @param setting the setting's name, for log lines
   * @param value the setting's value; null or blank lists none
   * @param allowAll whether {@value #ALL} names every tombstone; otherwise it is a key like any
   *     other
   */
  @Nonnull
  public static RetiredTombstoneKeys parse(
      @Nonnull final String setting, @Nullable final String value, final boolean allowAll) {
    final Set<String> keys =
        value == null
            ? Set.of()
            : Arrays.stream(value.split(","))
                .map(RetiredTombstoneKeys::normalize)
                .filter(key -> !key.isEmpty())
                .collect(Collectors.toUnmodifiableSet());
    final boolean all = allowAll && keys.contains(ALL);
    return new RetiredTombstoneKeys(
        setting,
        all ? keys.stream().filter(key -> !ALL.equals(key)).collect(Collectors.toSet()) : keys,
        all);
  }

  @Nonnull
  public static RetiredTombstoneKeys none(@Nonnull final String setting) {
    return new RetiredTombstoneKeys(setting, Set.of(), false);
  }

  public boolean contains(@Nonnull final RetiredTombstone tombstone) {
    return all || keys.contains(normalize(tombstone.key()));
  }

  /**
   * Logs each listed key that matches none of {@code tombstones}, so a mistyped entry doesn't
   * silently do nothing.
   */
  public void warnAboutUnmatched(@Nonnull final List<RetiredTombstone> tombstones) {
    final Set<String> tombstoneKeys =
        tombstones.stream()
            .map(tombstone -> normalize(tombstone.key()))
            .collect(Collectors.toSet());
    keys.stream()
        .filter(key -> !tombstoneKeys.contains(key))
        .sorted()
        .forEach(
            key ->
                log.warn(
                    "{} lists '{}', which matches no retired entity type or aspect", setting, key));
  }

  @Nonnull
  private static String normalize(@Nonnull final String key) {
    return key.trim().toLowerCase(Locale.ROOT);
  }
}
