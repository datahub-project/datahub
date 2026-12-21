package io.datahubproject.openapi.v3.controller;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;

import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthorizerChain;
import com.datahub.authorization.ConnectionReadAccess;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.connectionregistry.ClaimAuthorizer;
import com.linkedin.metadata.connectionregistry.ClaimIntent;
import com.linkedin.metadata.connectionregistry.ConnectionClaim;
import com.linkedin.metadata.connectionregistry.ConnectionClaimStore;
import com.linkedin.metadata.connectionregistry.InvalidClaimRequest;
import com.linkedin.metadata.connectionregistry.PlatformInstanceClaimService;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.openapi.platforminstance.AliasRequest;
import io.datahubproject.openapi.platforminstance.ClaimChangeResponse;
import io.datahubproject.openapi.platforminstance.ConnectionRef;
import io.datahubproject.openapi.platforminstance.PipelineRelease;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots.Snapshot;
import io.datahubproject.openapi.platforminstance.RunReport;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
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
  @Autowired private ConnectionClaimStore claimStore;
  @Autowired private AuthorizerChain authorizationChain;
  @Autowired private PlatformInstanceClaimService claimService;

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
    List<ConnectionClaim> claims = registryCache.getClaims();
    Set<String> platformFilter = parsePlatforms(platforms);
    List<ConnectionClaim> candidates =
        PlatformInstanceSnapshots.candidates(claims, null, platformFilter);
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
    if (matchesAny(ifNoneMatch, etag)) {
      return ResponseEntity.status(HttpStatus.NOT_MODIFIED).eTag(etag).build();
    }
    return ResponseEntity.ok().eTag(etag).body(snapshot);
  }

  @GetMapping(value = "/claims", produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "The claims the caller may read, each with what consumers do with it, for operators. "
              + "Filters by pipeline (holding or disagreeing) and platform, or names one connection, "
              + "read from storage at once. includeRemoved also lists soft-deleted claims and needs "
              + "the Manage Metadata Ingestion privilege.")
  public ResponseEntity<?> listClaims(
      HttpServletRequest request,
      @RequestParam(value = "pipeline", required = false) String pipeline,
      @RequestParam(value = "platforms", required = false) String platforms,
      @RequestParam(value = "connection", required = false) String connection,
      @RequestParam(value = "includeRemoved", defaultValue = "false") boolean includeRemoved) {
    // It scans storage past the cache, so it is not for every caller who may read a claim.
    if (includeRemoved
        && !ClaimAuthorizer.POLICIES.mayManage(session(request, "listRemovedPlatformInstances"))) {
      return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
    }
    Set<String> platformFilter = parsePlatforms(platforms);
    List<ConnectionClaim> stored;
    if (connection != null) {
      Urn urn = connectionUrn(new ConnectionRef(connection));
      if (urn == null) {
        return badRequest(NOT_A_CONNECTION);
      }
      ConnectionClaim claim = claimStore.load(urn);
      stored = claim == null || (claim.isRemoved() && !includeRemoved) ? List.of() : List.of(claim);
    } else {
      stored = includeRemoved ? claimStore.loadIncludingRemoved() : registryCache.getClaims();
    }
    List<ConnectionClaim> candidates =
        PlatformInstanceSnapshots.candidates(stored, pipeline, platformFilter);
    ConnectionReadAccess.Readable visible =
        readable(request, "listPlatformInstanceClaims", candidates);
    return ResponseEntity.ok(
        PlatformInstanceSnapshots.listing(
            visible.claims(), pipeline, platformFilter, visible.complete()));
  }

  @PostMapping(
      value = "/runs",
      consumes = MediaType.APPLICATION_JSON_VALUE,
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Report the connections one ingestion run read. The server decides and writes the claims, "
              + "releases those a complete run no longer presents, and returns what it did.")
  public ResponseEntity<?> reportRun(HttpServletRequest request, @RequestBody RunReport report) {
    OperationContext caller = session(request, "reportPlatformInstanceRun");
    return answer(
        () ->
            claimService.reportRun(
                caller,
                ClaimAuthorizer.POLICIES,
                report.pipeline(),
                Stream.ofNullable(report.claims())
                    .flatMap(List::stream)
                    .map(PlatformInstanceRegistryController::toIntent)
                    .toList(),
                report.complete(),
                report.platforms() == null
                    ? null
                    : report.platforms().stream()
                        .map(ClaimIntent::platformUrn)
                        .collect(Collectors.toSet()),
                report.normalizerVersion()));
  }

  @PostMapping(
      value = "/claims/manual",
      consumes = MediaType.APPLICATION_JSON_VALUE,
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Pin a connection to a platform instance by hand. A manual claim outranks every "
              + "connector's. Needs the Manage Metadata Ingestion privilege.")
  public ResponseEntity<?> claimManually(
      HttpServletRequest request, @RequestBody RunReport.ReportedClaim claim) {
    OperationContext caller = session(request, "claimPlatformInstanceManually");
    if (!ClaimAuthorizer.POLICIES.mayManage(caller)) {
      return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
    }
    return answer(
        () ->
            ClaimChangeResponse.of(
                claimService.claimManually(caller, ClaimAuthorizer.POLICIES, toIntent(claim))));
  }

  @PostMapping(
      value = "/claims/unclaim",
      consumes = MediaType.APPLICATION_JSON_VALUE,
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Hand a manual claim back to the recipes that ingest the connection, or withdraw it "
              + "when they agree on no instance. Needs the Manage Metadata Ingestion privilege.")
  public ResponseEntity<?> unclaim(
      HttpServletRequest request, @RequestBody ConnectionRef connection) {
    OperationContext caller = session(request, "unclaimPlatformInstance");
    if (!ClaimAuthorizer.POLICIES.mayManage(caller)) {
      return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
    }
    Urn urn = connectionUrn(connection);
    if (urn == null) {
      return badRequest(NOT_A_CONNECTION);
    }
    return ResponseEntity.ok(
        ClaimChangeResponse.of(claimService.unclaim(caller, ClaimAuthorizer.POLICIES, urn)));
  }

  private static final String NOT_A_CONNECTION =
      "The connection must be a dataPlatformConnection URN.";

  @PostMapping(
      value = "/claims/release",
      consumes = MediaType.APPLICATION_JSON_VALUE,
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Take a pipeline off platform instance claims, as its own run does when it stops "
              + "ingesting a connection. For a recipe deleted without a last run. Set dryRun to "
              + "see what would be released. Needs the Manage Metadata Ingestion privilege and "
              + "permission to update each connection.")
  public ResponseEntity<?> releasePipeline(
      HttpServletRequest request, @RequestBody PipelineRelease release) {
    OperationContext caller = session(request, "releasePlatformInstancePipeline");
    if (!ClaimAuthorizer.POLICIES.mayManage(caller)) {
      return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
    }
    return answer(
        () ->
            claimService.releasePipeline(
                caller,
                ClaimAuthorizer.POLICIES,
                release.pipeline(),
                release.connections() == null
                    ? null
                    : release.connections().stream()
                        .map(PlatformInstanceRegistryController::namedConnection)
                        .toList(),
                Boolean.TRUE.equals(release.dryRun())));
  }

  @PostMapping(
      value = "/aliases",
      consumes = MediaType.APPLICATION_JSON_VALUE,
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Make another address of a claimed server, such as a load balancer, resolve to that "
              + "server's claim. Needs the Manage Metadata Ingestion privilege.")
  public ResponseEntity<?> addAlias(HttpServletRequest request, @RequestBody AliasRequest alias) {
    OperationContext caller = session(request, "addPlatformInstanceAlias");
    if (!ClaimAuthorizer.POLICIES.mayManage(caller)) {
      return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
    }
    return answer(
        () ->
            ClaimChangeResponse.of(
                claimService.addAlias(
                    caller,
                    ClaimAuthorizer.POLICIES,
                    ClaimIntent.platformUrn(alias.platform()),
                    alias.namespace(),
                    namedConnection(alias.aliasOf()))));
  }

  @PostMapping(
      value = "/aliases/remove",
      consumes = MediaType.APPLICATION_JSON_VALUE,
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Remove an alias, so a recipe that reaches the address may claim it. Needs the Manage "
              + "Metadata Ingestion privilege.")
  public ResponseEntity<?> removeAlias(
      HttpServletRequest request, @RequestBody ConnectionRef connection) {
    OperationContext caller = session(request, "removePlatformInstanceAlias");
    if (!ClaimAuthorizer.POLICIES.mayManage(caller)) {
      return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
    }
    Urn urn = connectionUrn(connection);
    if (urn == null) {
      return badRequest(NOT_A_CONNECTION);
    }
    return ResponseEntity.ok(
        ClaimChangeResponse.of(claimService.removeAlias(caller, ClaimAuthorizer.POLICIES, urn)));
  }

  /** The body of a 400, so a client can show what was wrong with its request. */
  public record BadRequest(@Nonnull String error) {}

  private static ResponseEntity<BadRequest> badRequest(@Nonnull String error) {
    return ResponseEntity.badRequest().body(new BadRequest(error));
  }

  /** Runs a write on claims; a request the claim types refuse is the client's error. */
  private static ResponseEntity<?> answer(@Nonnull Supplier<Object> write) {
    try {
      return ResponseEntity.ok(write.get());
    } catch (InvalidClaimRequest e) {
      return badRequest(e.getMessage());
    }
  }

  @Nullable
  private static Urn connectionUrn(@Nullable ConnectionRef ref) {
    if (ref == null || ref.connection() == null || ref.connection().isBlank()) {
      return null;
    }
    try {
      Urn urn = Urn.createFromString(ref.connection());
      return DATA_PLATFORM_CONNECTION_ENTITY_NAME.equals(urn.getEntityType()) ? urn : null;
    } catch (java.net.URISyntaxException e) {
      return null;
    }
  }

  /** One connection of a request that names several. */
  @Nonnull
  private static Urn namedConnection(@Nullable String connection) {
    Urn urn = connectionUrn(new ConnectionRef(connection));
    if (urn == null) {
      throw new InvalidClaimRequest("Each connection must be a dataPlatformConnection URN.");
    }
    return urn;
  }

  private static ClaimIntent toIntent(@Nullable RunReport.ReportedClaim claim) {
    if (claim == null) {
      throw new InvalidClaimRequest("A claim is empty.");
    }
    return ClaimIntent.of(
        claim.platform(), claim.namespace(), claim.instance(), claim.env(), claim.fingerprints());
  }

  /** The claims are read from the cache as the system, so this is the only check. */
  private ConnectionReadAccess.Readable readable(
      HttpServletRequest request, String action, List<ConnectionClaim> claims) {
    return ConnectionReadAccess.readable(session(request, action), authorizationChain, claims);
  }

  private OperationContext session(HttpServletRequest request, String action) {
    Authentication authentication = AuthenticationContext.getAuthentication();
    return OperationContext.asSession(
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
  }

  /**
   * If-None-Match compares weakly and may list several tags: a compressing proxy turns {@code "v"}
   * into {@code W/"v"}, which an exact match would answer with the full snapshot every time.
   */
  static boolean matchesAny(@Nullable String ifNoneMatch, @Nonnull String etag) {
    if (ifNoneMatch == null) {
      return false;
    }
    // Read tag by tag, so a comma or an asterisk inside a quoted tag is part of that tag.
    Matcher tags = ENTITY_TAG.matcher(ifNoneMatch);
    while (tags.find()) {
      if (tags.group(2) == null || ("\"" + tags.group(2) + "\"").equals(etag)) {
        return true;
      }
    }
    return false;
  }

  /** A bare {@code *}, or an entity tag with an optional weak prefix. */
  private static final Pattern ENTITY_TAG = Pattern.compile("\\*|(W/)?\"([^\"]*)\"");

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
