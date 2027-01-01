package io.datahubproject.openapi.platforminstance;

import java.util.List;
import javax.annotation.Nullable;

/**
 * What one ingestion run observed: the connections it read and the instance its recipe gives each.
 * The server decides and writes the claims; the run only reports.
 *
 * @param pipeline the recipe's pipeline name
 * @param complete whether the run read every connection it was configured for; claims it no longer
 *     presents are released only after a complete run
 * @param platforms the platforms whose claims a complete run may release; null means the platforms
 *     it presented
 * @param claims one entry per connection the run read
 * @param normalizerVersion the version of the key rules the client built its namespaces with, so a
 *     rejected namespace can say whether the client or the server is behind
 */
public record RunReport(
    @Nullable String pipeline,
    boolean complete,
    @Nullable List<String> platforms,
    @Nullable List<ReportedClaim> claims,
    @Nullable Integer normalizerVersion) {

  /**
   * @param platform the platform id, for example {@code postgres}
   * @param namespace the connection's canonical namespace
   * @param instance the recipe's platform instance, or null when it sets none
   * @param env the recipe's env
   * @param fingerprints server identities the run read, used to tell two servers apart
   */
  public record ReportedClaim(
      String platform,
      String namespace,
      @Nullable String instance,
      @Nullable String env,
      @Nullable List<String> fingerprints) {}
}
