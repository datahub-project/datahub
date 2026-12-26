package io.datahubproject.openlineage.registry;

import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import java.util.HashMap;
import java.util.Map;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.json.JSONArray;
import org.json.JSONObject;

/** The registry as served by {@code GET /openapi/v3/platform-instances/snapshot}. */
@Slf4j
public final class SnapshotPlatformInstanceRegistry implements PlatformInstanceRegistry {

  private final Map<String, Claim> claims;

  // Connections whose claim does not resolve because recipes disagree, with the server's words
  // for who uses which.
  private final Map<String, String> conflicts;
  private final boolean complete;

  public SnapshotPlatformInstanceRegistry(@Nonnull Map<String, Claim> claimsByPlatformAndKey) {
    this(claimsByPlatformAndKey, Map.of());
  }

  public SnapshotPlatformInstanceRegistry(
      @Nonnull Map<String, Claim> claimsByPlatformAndKey,
      @Nonnull Map<String, String> conflictsByPlatformAndKey) {
    this(claimsByPlatformAndKey, conflictsByPlatformAndKey, true);
  }

  /**
   * @param complete whether the snapshot's token may read every claim, so that a connection the
   *     snapshot does not list has none
   */
  private SnapshotPlatformInstanceRegistry(
      @Nonnull Map<String, Claim> claimsByPlatformAndKey,
      @Nonnull Map<String, String> conflictsByPlatformAndKey,
      boolean complete) {
    this.claims = Map.copyOf(claimsByPlatformAndKey);
    this.conflicts = Map.copyOf(conflictsByPlatformAndKey);
    this.complete = complete;
  }

  /** Parses a snapshot response body. */
  @Nonnull
  public static SnapshotPlatformInstanceRegistry fromJson(@Nonnull String body) {
    JSONObject snapshot = new JSONObject(body);
    int serverVersion = snapshot.optInt("normalizerVersion", ConnectionKeys.NORMALIZER_VERSION);
    if (serverVersion != ConnectionKeys.NORMALIZER_VERSION) {
      log.warn(
          "Platform instance registry normalizer version mismatch: server {}, client {}. Some"
              + " connections may not resolve.",
          serverVersion,
          ConnectionKeys.NORMALIZER_VERSION);
    }
    boolean complete = snapshot.optBoolean("complete", true);
    if (!complete) {
      log.warn(
          "The DataHub token may read only some platform instance claims, so connections whose"
              + " claim it cannot read do not resolve. Grant it READ on every"
              + " dataPlatformConnection to resolve them all.");
    }
    Map<String, Claim> claims = new HashMap<>();
    int otherVersion = 0;
    JSONArray entries = snapshot.optJSONArray("entries");
    for (int i = 0; entries != null && i < entries.length(); i++) {
      JSONObject entry = entries.getJSONObject(i);
      String platform = entry.optString("platform", null);
      String key = entry.optString("key", null);
      if (platform != null && key != null) {
        claims.put(
            index(platform, key),
            new Claim(
                nullableString(entry, "instance"),
                nullableString(entry, "env"),
                nullableString(entry, "dispute")));
        // A claim keyed by other rules may be under another key for the same server.
        if (entry.has("normalizerVersion")
            && !entry.isNull("normalizerVersion")
            && entry.getInt("normalizerVersion") != ConnectionKeys.NORMALIZER_VERSION) {
          otherVersion++;
        }
      }
    }
    if (otherVersion > 0) {
      log.warn(
          "{} platform instance claims were keyed by another normalizer version than this"
              + " client's ({}): some of their connections may not resolve. Run the producing"
              + " pipelines with a matching DataHub version.",
          otherVersion,
          ConnectionKeys.NORMALIZER_VERSION);
    }
    Map<String, String> conflicts = new HashMap<>();
    JSONArray conflicted = snapshot.optJSONArray("conflicted");
    for (int i = 0; conflicted != null && i < conflicted.length(); i++) {
      JSONObject entry = conflicted.getJSONObject(i);
      String platform = entry.optString("platform", null);
      String key = entry.optString("key", null);
      if (platform != null && key != null) {
        conflicts.put(index(platform, key), entry.optString("dispute"));
      }
    }
    return new SnapshotPlatformInstanceRegistry(claims, conflicts, complete);
  }

  @Nonnull
  public static String index(@Nonnull String platform, @Nonnull String connectionId) {
    return platform + "|" + connectionId;
  }

  public int size() {
    return claims.size();
  }

  @Nullable
  @Override
  public Claim get(@Nonnull String platform, @Nonnull String connectionId) {
    return claims.get(index(platform, connectionId));
  }

  @Nullable
  @Override
  public String conflict(@Nonnull String platform, @Nonnull String connectionId) {
    return conflicts.get(index(platform, connectionId));
  }

  @Override
  public boolean isKnown(@Nonnull String platform, @Nonnull String connectionId) {
    String index = index(platform, connectionId);
    return complete || claims.containsKey(index) || conflicts.containsKey(index);
  }

  @Nullable
  private static String nullableString(JSONObject object, String field) {
    return !object.has(field) || object.isNull(field) ? null : object.getString(field);
  }
}
