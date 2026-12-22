package com.linkedin.metadata.connectionregistry;

import java.util.List;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;

/**
 * Connection addresses that are known to stand for several servers. Only there does a different
 * server fingerprint mean that recipes reach different servers. On any other address it more likely
 * means the server was replaced or failed over, and a recipe that has not run since still lists the
 * old one.
 */
final class SharedAddresses {

  private static final List<Pattern> SHARED =
      List.of(
          // One Athena endpoint serves every AWS account in its region.
          Pattern.compile("athena://athena\\.[^:/]+"),
          // OpenLineage writes a Redshift endpoint as {cluster}.{region}, without the part that is
          // unique to the account, and two accounts may use one cluster name.
          Pattern.compile("redshift://[^.:/]+\\.[a-z]{2,}(?:-[a-z]+)+-[0-9]+:[0-9]+"));

  private SharedAddresses() {}

  static boolean contains(@Nonnull String connectionNamespace) {
    return SHARED.stream().anyMatch(p -> p.matcher(connectionNamespace).matches());
  }
}
