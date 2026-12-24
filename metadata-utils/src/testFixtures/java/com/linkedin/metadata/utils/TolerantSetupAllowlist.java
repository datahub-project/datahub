package com.linkedin.metadata.utils;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;

/**
 * The test classes still allowed to turn unknown-data tolerance on in a setup method, read from
 * {@code tolerant-setup-allowlist.txt} next to this class. The list only shrinks.
 */
final class TolerantSetupAllowlist {

  private static final String RESOURCE = "tolerant-setup-allowlist.txt";

  static final Set<String> LISTED = load();

  private TolerantSetupAllowlist() {}

  /**
   * Whether the test class, a class it extends or a class it is nested in is listed. A setup method
   * inherited from a listed base class runs for each subclass, so the base class covers them.
   */
  static boolean allows(@Nonnull final Class<?> testClass, @Nonnull final Set<String> listed) {
    for (Class<?> type = testClass; type != null; type = type.getSuperclass()) {
      for (Class<?> enclosing = type;
          enclosing != null;
          enclosing = enclosing.getEnclosingClass()) {
        if (listed.contains(enclosing.getName())) {
          return true;
        }
      }
    }
    return false;
  }

  private static Set<String> load() {
    try (InputStream in = TolerantSetupAllowlist.class.getResourceAsStream(RESOURCE)) {
      if (in == null) {
        throw new IllegalStateException(RESOURCE + " is missing from the test fixtures");
      }
      try (BufferedReader reader =
          new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
        return reader
            .lines()
            .map(String::trim)
            .filter(line -> !line.isEmpty() && !line.startsWith("#"))
            .collect(Collectors.toUnmodifiableSet());
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
