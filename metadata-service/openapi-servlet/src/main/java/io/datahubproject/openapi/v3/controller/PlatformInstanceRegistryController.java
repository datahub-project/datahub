package io.datahubproject.openapi.v3.controller;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;

import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthorizerChain;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache.Claim;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.openapi.platforminstance.ConnectionReadAccess;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots.ClaimedConnections;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots.Snapshot;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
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
 * can resolve every connection they see from memory instead of calling GMS per dataset. Building
 * the snapshot is {@link PlatformInstanceSnapshots}; what a caller may read is {@link
 * ConnectionReadAccess}.
 *
 * <p>The snapshot carries connection keys as hashes because a consumer only needs to match its own
 * connection, not read anyone else's. The hash is not a privacy control: hostnames and account ids
 * are guessable, so a SHA-256 of one can be brute-forced. Do not rely on it to keep them secret.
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

  private final PlatformInstanceSnapshots snapshots = new PlatformInstanceSnapshots();

  @GetMapping(value = "/snapshot", produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Every claimed connection as (platform, hashed key) → (instance, env). Supports "
              + "If-None-Match with the returned ETag.")
  public ResponseEntity<Snapshot> getSnapshot(
      HttpServletRequest request,
      @RequestParam(value = "platforms", required = false) String platforms,
      @RequestHeader(value = HttpHeaders.IF_NONE_MATCH, required = false) String ifNoneMatch) {
    List<Claim> claims = registryCache.getClaims();
    Set<String> platformFilter = parsePlatforms(platforms);
    List<Claim> candidates = PlatformInstanceSnapshots.candidates(claims, null, platformFilter);
    ConnectionReadAccess.Readable visible =
        readable(request, "getPlatformInstanceSnapshot", candidates);
    // Only a caller who can read every claim of the type shares the memoized snapshot.
    Snapshot snapshot =
        visible.complete() && visible.claims() == candidates
            ? snapshots.snapshotFor(claims, platformFilter)
            : PlatformInstanceSnapshots.buildSnapshot(
                PlatformInstanceSnapshots.toEntries(visible.claims(), null),
                PlatformInstanceSnapshots.toConflicted(visible.claims(), null),
                visible.complete());
    String etag = "\"" + snapshot.getVersion() + "\"";
    if (etag.equals(ifNoneMatch)) {
      return ResponseEntity.status(HttpStatus.NOT_MODIFIED).eTag(etag).build();
    }
    return ResponseEntity.ok().eTag(etag).body(snapshot);
  }

  @GetMapping(value = "/claims", produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Connections whose claim lists the given pipeline, holding it or disagreeing with it. An "
              + "ingestion run uses it to find the claims it no longer presents.")
  public ResponseEntity<ClaimedConnections> getClaimedConnections(
      HttpServletRequest request,
      @RequestParam(value = "pipeline") String pipeline,
      @RequestParam(value = "platforms", required = false) String platforms) {
    Set<String> platformFilter = parsePlatforms(platforms);
    List<Claim> candidates =
        PlatformInstanceSnapshots.candidates(registryCache.getClaims(), pipeline, platformFilter);
    ConnectionReadAccess.Readable visible =
        readable(request, "getPlatformInstanceClaims", candidates);
    return ResponseEntity.ok(
        PlatformInstanceSnapshots.listing(
            visible.claims(), pipeline, platformFilter, visible.complete()));
  }

  /** The claims are read from the cache as the system, so this is the only check. */
  private ConnectionReadAccess.Readable readable(
      HttpServletRequest request, String action, List<Claim> claims) {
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
    return ConnectionReadAccess.readable(opContext, authorizationChain, claims);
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
}
