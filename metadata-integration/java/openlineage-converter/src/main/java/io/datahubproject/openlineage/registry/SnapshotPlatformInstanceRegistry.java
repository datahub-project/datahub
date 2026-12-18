package io.datahubproject.openlineage.registry;

import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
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

  // Connections whose claim does not resolve because recipes disagree, with who uses which.
  private final Map<String, String> conflicts;

  public SnapshotPlatformInstanceRegistry(@Nonnull Map<String, Claim> claimsByPlatformAndKey) {
    this(claimsByPlatformAndKey, Map.of());
  }

  public SnapshotPlatformInstanceRegistry(
      @Nonnull Map<String, Claim> claimsByPlatformAndKey,
      @Nonnull Map<String, String> conflictsByPlatformAndKey) {
    this.claims = Map.copyOf(claimsByPlatformAndKey);
    this.conflicts = Map.copyOf(conflictsByPlatformAndKey);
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
            new Claim(
                nullableString(entry, "instance"),
                nullableString(entry, "env"),
                entry.optJSONArray("conflicts") == null ? null : describeDisputed(entry)));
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
        conflicts.put(index(platform, key), describeConflict(entry));
      }
    }
    return new SnapshotPlatformInstanceRegistry(claims, conflicts);
  }

  /** A pipeline on a claim and the instance it uses; a null instance means it uses none. */
  public record PipelineUse(@Nonnull String pipeline, @Nullable String instance) {}

  private static String describeConflict(JSONObject entry) {
    List<String> claimedBy = new ArrayList<>();
    JSONArray holders = entry.optJSONArray("claimedBy");
    for (int i = 0; holders != null && i < holders.length(); i++) {
      claimedBy.add(holders.getString(i));
    }
    return describeConflict(nullableString(entry, "instance"), claimedBy, uses(entry));
  }

  private static String describeDisputed(JSONObject entry) {
    return describeDisputed(nullableString(entry, "instance"), uses(entry));
  }

  private static List<PipelineUse> uses(JSONObject entry) {
    List<PipelineUse> uses = new ArrayList<>();
    JSONArray others = entry.optJSONArray("conflicts");
    for (int i = 0; others != null && i < others.length(); i++) {
      JSONObject other = others.getJSONObject(i);
      uses.add(
          new PipelineUse(other.optString("pipeline", "?"), nullableString(other, "instance")));
    }
    return uses;
  }

  /**
   * Who uses which instance on a claim recipes disagree on. The address is not part of it. Shared
   * with the GMS OpenLineage endpoint, so both say the same thing.
   */
  @Nonnull
  public static String describeConflict(
      @Nullable String instance,
      @Nonnull List<String> claimedBy,
      @Nonnull List<PipelineUse> conflicts) {
    List<String> uses = new ArrayList<>();
    for (String pipeline : claimedBy) {
      uses.add(pipeline + " uses " + instanceText(instance));
    }
    for (PipelineUse other : conflicts) {
      uses.add(other.pipeline() + " uses " + instanceText(other.instance()));
    }
    return "recipes disagree on its platform instance (" + String.join("; ", uses) + ")";
  }

  /**
   * Who disagrees with a claim that still resolves because it resolved before they did. The
   * disagreeing recipes' tables may resolve to this claim's instance by mistake.
   */
  @Nonnull
  public static String describeDisputed(
      @Nullable String instance, @Nonnull List<PipelineUse> conflicts) {
    String target = instanceText(instance);
    List<String> uses = new ArrayList<>();
    for (PipelineUse other : conflicts) {
      uses.add(other.pipeline() + " uses " + instanceText(other.instance()));
    }
    return "resolved to "
        + target
        + ", which it resolved to before other recipes disagreed ("
        + String.join("; ", uses)
        + "); tables those recipes ingest may resolve to "
        + target
        + " by mistake";
  }

  private static String instanceText(@Nullable String instance) {
    return instance == null ? "no instance" : instance;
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
  @Override
  public String conflict(@Nonnull String platform, @Nonnull String connectionId) {
    return conflicts.get(index(platform, connectionId));
  }

  @Nullable
  private static String nullableString(JSONObject object, String field) {
    return !object.has(field) || object.isNull(field) ? null : object.getString(field);
  }
}
