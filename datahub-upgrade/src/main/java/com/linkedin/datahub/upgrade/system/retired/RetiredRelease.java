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

  private static final Pattern VERSION = Pattern.compile("v?(\\d{1,9})\\.(\\d{1,9})(?:[.\\-].*)?");

  private static final Comparator<RetiredRelease> ORDER =
      Comparator.comparingInt(RetiredRelease::major).thenComparingInt(RetiredRelease::minor);

  /**
   * The release of {@code version}, or empty when it can't be read: null, blank, anything that
   * doesn't start with major.minor, or release 0.0, which a build without a version tag reports
   * (such as {@code 0.0.0-dev}) and which names no release.
   */
  @Nonnull
  public static Optional<RetiredRelease> ofVersion(@Nullable final String version) {
    if (version == null) {
      return Optional.empty();
    }
    final Matcher matcher = VERSION.matcher(version.trim());
    if (!matcher.matches()) {
      return Optional.empty();
    }
    final int major = Integer.parseInt(matcher.group(1));
    final int minor = Integer.parseInt(matcher.group(2));
    return major == 0 && minor == 0
        ? Optional.empty()
        : Optional.of(new RetiredRelease(major, minor));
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
