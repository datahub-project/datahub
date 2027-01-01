package com.linkedin.datahub.upgrade.system.retired;

import java.util.Comparator;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * A release, as the retired-entity cleanup counts them: the major.minor of an image version, so
 * {@code v2.5.3} and its hotfix {@code v2.5.4} are both release 2.5.
 */
public record RetiredRelease(int major, int minor) implements Comparable<RetiredRelease> {

  /**
   * The version the build reports when {@code git describe} gave no version tag. It names no
   * release, so a build that reports it never counts.
   */
  static final String UNKNOWN_VERSION = "0.0.0-dev";

  private static final Pattern VERSION = Pattern.compile("v?(\\d{1,9})\\.(\\d{1,9})(?:[.\\-].*)?");

  private static final Comparator<RetiredRelease> ORDER =
      Comparator.comparingInt(RetiredRelease::major).thenComparingInt(RetiredRelease::minor);

  /**
   * The release of {@code version}, or empty when it can't be read: null, blank, the unknown
   * version, or anything that doesn't start with major.minor.
   */
  @Nonnull
  public static Optional<RetiredRelease> ofVersion(@Nullable final String version) {
    if (version == null || UNKNOWN_VERSION.equals(version.trim())) {
      return Optional.empty();
    }
    final Matcher matcher = VERSION.matcher(version.trim());
    if (!matcher.matches()) {
      return Optional.empty();
    }
    return Optional.of(
        new RetiredRelease(Integer.parseInt(matcher.group(1)), Integer.parseInt(matcher.group(2))));
  }

  /** The release a recorded {@link #toString()} names, or empty for null or anything else. */
  @Nonnull
  public static Optional<RetiredRelease> parse(@Nullable final String release) {
    return release == null || release.indexOf('.') != release.lastIndexOf('.')
        ? Optional.empty()
        : ofVersion(release);
  }

  @Override
  public int compareTo(@Nonnull final RetiredRelease other) {
    return ORDER.compare(this, other);
  }

  /** {@code major.minor}, as the history records it. */
  @Nonnull
  @Override
  public String toString() {
    return major + "." + minor;
  }
}
