package io.datahubproject.openapi.v3.controller;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static com.linkedin.metadata.connectionregistry.ConnectionKeys.NORMALIZER_VERSION;

import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizerChain;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.metadata.authorization.ApiOperation;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache.Claim;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.openapi.exception.UnauthorizedException;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Serves the platform instance registry as one snapshot, so consumers (BI sources, Spark, Airflow)
 * can resolve every connection they see from memory instead of calling GMS per dataset.
 *
 * <p>The snapshot carries only hashed connection keys: it is downloaded by every job, so it must
 * not spread internal hostnames or account ids. Readable namespaces stay on the connection entity
 * itself.
 */
@RestController("PlatformInstanceRegistryController")
@RequestMapping("/openapi/v3/platform-instances")
@Slf4j
@Tag(
    name = "Platform Instance Registry",
    description = "Resolve connections to the platform instance that claimed them.")
public class PlatformInstanceRegistryController {

  @Autowired private PlatformInstanceRegistryCache registryCache;
  @Autowired private AuthorizerChain authorizationChain;

  @Qualifier("systemOperationContext")
  @Autowired
  private OperationContext systemOperationContext;

  @GetMapping(value = "/snapshot", produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Every claimed connection as (platform, hashed key) → (instance, env). Supports "
              + "If-None-Match with the returned ETag.")
  public ResponseEntity<Snapshot> getSnapshot(
      HttpServletRequest request,
      @RequestParam(value = "platforms", required = false) String platforms,
      @RequestHeader(value = HttpHeaders.IF_NONE_MATCH, required = false) String ifNoneMatch) {
    authorizeRead(request, "getPlatformInstanceSnapshot");

    // Claims are read as the system: the caller is authorized for the entity type above, and the
    // snapshot exposes only hashed keys.
    Snapshot snapshot =
        buildSnapshot(toEntries(registryCache.getClaims(), parsePlatforms(platforms)));
    String etag = "\"" + snapshot.getVersion() + "\"";
    if (etag.equals(ifNoneMatch)) {
      return ResponseEntity.status(HttpStatus.NOT_MODIFIED).eTag(etag).build();
    }
    return ResponseEntity.ok().eTag(etag).body(snapshot);
  }

  @GetMapping(value = "/claims", produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Connections whose claim lists the given pipeline. An ingestion run uses it to find the "
              + "claims it no longer presents.")
  public ResponseEntity<ClaimedConnections> getClaimedConnections(
      HttpServletRequest request,
      @RequestParam(value = "claimedBy") String claimedBy,
      @RequestParam(value = "platforms", required = false) String platforms) {
    authorizeRead(request, "getPlatformInstanceClaims");
    return ResponseEntity.ok(
        claimedBy(registryCache.getClaims(), claimedBy, parsePlatforms(platforms)));
  }

  private void authorizeRead(HttpServletRequest request, String action) {
    Authentication authentication = AuthenticationContext.getAuthentication();
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(),
                    request,
                    action,
                    DATA_PLATFORM_CONNECTION_ENTITY_NAME),
            authorizationChain,
            authentication,
            true);
    if (!AuthUtil.isAPIAuthorizedEntityType(
        opContext, ApiOperation.READ, DATA_PLATFORM_CONNECTION_ENTITY_NAME)) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr()
              + " is unauthorized to read "
              + DATA_PLATFORM_CONNECTION_ENTITY_NAME);
    }
  }

  @Nullable
  private static Set<String> parsePlatforms(@Nullable String platforms) {
    if (platforms == null || platforms.isBlank()) {
      return null;
    }
    return Arrays.stream(platforms.split(","))
        .map(String::trim)
        .filter(p -> !p.isEmpty())
        .collect(Collectors.toSet());
  }

  @VisibleForTesting
  static List<Entry> toEntries(@Nonnull List<Claim> claims, @Nullable Set<String> platforms) {
    return claims.stream()
        .filter(c -> platforms == null || platforms.contains(c.getPlatform()))
        .map(
            c ->
                Entry.builder()
                    .platform(c.getPlatform())
                    .key(c.getKey())
                    .instance(c.getInstance())
                    .env(c.getEnv())
                    .build())
        .toList();
  }

  @VisibleForTesting
  static ClaimedConnections claimedBy(
      @Nonnull List<Claim> claims, @Nonnull String pipeline, @Nullable Set<String> platforms) {
    return new ClaimedConnections(
        claims.stream()
            .filter(c -> c.getClaimedBy().contains(pipeline))
            .filter(c -> platforms == null || platforms.contains(c.getPlatform()))
            .map(c -> new ClaimedConnection(c.getUrn().toString(), c.getPlatform()))
            .sorted(Comparator.comparing(ClaimedConnection::getUrn))
            .toList());
  }

  @VisibleForTesting
  static Snapshot buildSnapshot(@Nonnull List<Entry> unsorted) {
    List<Entry> entries =
        unsorted.stream()
            .sorted(Comparator.comparing(Entry::getPlatform).thenComparing(Entry::getKey))
            .toList();
    StringBuilder canonical = new StringBuilder().append(NORMALIZER_VERSION);
    for (Entry e : entries) {
      canonical
          .append('\n')
          .append(e.getPlatform())
          .append('|')
          .append(e.getKey())
          .append('|')
          .append(e.getInstance() == null ? "" : e.getInstance())
          .append('|')
          .append(e.getEnv() == null ? "" : e.getEnv());
    }
    return Snapshot.builder()
        .version(sha256(canonical.toString()).substring(0, 16))
        .normalizerVersion(NORMALIZER_VERSION)
        .keyHash("sha256")
        // Set once GMS can resolve tagged lineage edges on write; until then clients must not tag.
        .acceptsTags(false)
        .entries(entries)
        .build();
  }

  private static String sha256(String input) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      return HexFormat.of().formatHex(digest.digest(input.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is not available", e);
    }
  }

  @Value
  @Builder
  public static class Snapshot {
    /** Content hash of the snapshot; also the ETag. */
    String version;

    int normalizerVersion;
    String keyHash;
    boolean acceptsTags;
    List<Entry> entries;
  }

  @Value
  public static class ClaimedConnections {
    List<ClaimedConnection> connections;
  }

  @Value
  public static class ClaimedConnection {
    String urn;
    String platform;
  }

  @Value
  @Builder
  public static class Entry {
    String platform;

    /** The connection entity id: sha256 of platform | namespace [| scope]. */
    String key;

    /** Instance id, or null when the connection is claimed with no instance. */
    @Nullable String instance;

    @Nullable String env;
  }
}
