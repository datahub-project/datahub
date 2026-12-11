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

  public SnapshotPlatformInstanceRegistry(@Nonnull Map<String, Claim> claimsByPlatformAndKey) {
    this.claims = Map.copyOf(claimsByPlatformAndKey);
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
    Map<String, Claim> claims = new HashMap<>();
    int otherVersion = 0;
    JSONArray entries = snapshot.optJSONArray("entries");
    for (int i = 0; entries != null && i < entries.length(); i++) {
      JSONObject entry = entries.getJSONObject(i);
      String platform = entry.optString("platform", null);
      String key = entry.optString("key", null);
      if (platform != null
          && key != null
          && !isWithdrawn(nullableString(entry, "state"), nullableString(entry, "instance"))) {
        claims.put(
            index(platform, key),
            new Claim(nullableString(entry, "instance"), nullableString(entry, "env")));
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
    return new SnapshotPlatformInstanceRegistry(claims);
  }

  /**
   * A retired claim with no instance: the pipeline that claimed the connection dropped its
   * platform_instance, so the claim no longer says anything and resolves like no claim at all.
   */
  public static boolean isWithdrawn(@Nullable String state, @Nullable String instance) {
    return "RETIRED".equals(state) && instance == null;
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
  private static String nullableString(JSONObject object, String field) {
    return object.isNull(field) ? null : object.getString(field);
  }
}
