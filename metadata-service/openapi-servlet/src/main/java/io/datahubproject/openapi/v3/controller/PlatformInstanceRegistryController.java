package io.datahubproject.openapi.v3.controller;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static com.linkedin.metadata.Constants.INGESTION_SOURCE_ENTITY_NAME;

import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizerChain;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.authorization.ApiOperation;
import com.linkedin.metadata.connectionregistry.ClaimAuthorizer;
import com.linkedin.metadata.connectionregistry.ClaimIntent;
import com.linkedin.metadata.connectionregistry.ClaimOutcome;
import com.linkedin.metadata.connectionregistry.PlatformInstanceClaimService;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache.Claim;
import com.linkedin.metadata.connectionregistry.RunResult;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.openapi.platforminstance.AliasRequest;
import io.datahubproject.openapi.platforminstance.ConnectionReadAccess;
import io.datahubproject.openapi.platforminstance.ConnectionRef;
import io.datahubproject.openapi.platforminstance.PipelineRelease;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots.ClaimedConnections;
import io.datahubproject.openapi.platforminstance.PlatformInstanceSnapshots.Snapshot;
import io.datahubproject.openapi.platforminstance.RunReport;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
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

  /**
   * Only the server writes claims, as the system; a caller needs CREATE or UPDATE on each
   * connection it claims or releases.
   */
  private static final ClaimAuthorizer CLAIM_AUTHORIZER =
      new ClaimAuthorizer() {
        @Override
        public boolean mayUpdate(OperationContext caller, Urn connection, boolean exists) {
          return AuthUtil.isAPIAuthorizedEntityUrns(
              caller, exists ? ApiOperation.UPDATE : ApiOperation.CREATE, List.of(connection));
        }

        @Override
        public boolean mayRead(OperationContext caller, Urn connection) {
          return AuthUtil.isAPIAuthorizedEntityUrns(caller, ApiOperation.READ, List.of(connection));
        }
      };

  @PostMapping(
      value = "/runs",
      consumes = MediaType.APPLICATION_JSON_VALUE,
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Report the connections one ingestion run read. The server decides and writes the claims, "
              + "releases those a complete run no longer presents, and returns what it did.")
  public ResponseEntity<RunResult> reportRun(
      HttpServletRequest request, @RequestBody RunReport report) {
    if (report.pipeline() == null
        || report.pipeline().isBlank()
        || !Stream.ofNullable(report.claims())
            .flatMap(List::stream)
            .allMatch(PlatformInstanceRegistryController::isWellFormed)) {
      return ResponseEntity.badRequest().build();
    }
    List<ClaimIntent> intents =
        Stream.ofNullable(report.claims())
            .flatMap(List::stream)
            .map(PlatformInstanceRegistryController::toIntent)
            .toList();
    Set<Urn> platforms =
        report.platforms() == null
            ? null
            : report.platforms().stream()
                .map(PlatformInstanceRegistryController::platformUrn)
                .collect(Collectors.toSet());
    return ResponseEntity.ok(
        claimService.reportRun(
            session(request, "reportPlatformInstanceRun"),
            CLAIM_AUTHORIZER,
            report.pipeline(),
            intents,
            report.complete(),
            platforms));
  }

  @PostMapping(
      value = "/claims/manual",
      consumes = MediaType.APPLICATION_JSON_VALUE,
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Pin a connection to a platform instance by hand. A manual claim outranks every "
              + "connector's. Needs the Manage Metadata Ingestion privilege.")
  public ResponseEntity<ClaimOutcome> claimManually(
      HttpServletRequest request, @RequestBody RunReport.ReportedClaim claim) {
    OperationContext caller = session(request, "claimPlatformInstanceManually");
    if (!mayManageClaims(caller)) {
      return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
    }
    if (!isWellFormed(claim)) {
      return ResponseEntity.badRequest().build();
    }
    return ResponseEntity.ok(claimService.claimManually(caller, CLAIM_AUTHORIZER, toIntent(claim)));
  }

  @PostMapping(
      value = "/claims/unclaim",
      consumes = MediaType.APPLICATION_JSON_VALUE,
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Hand a manual claim back to the recipes that ingest the connection, or withdraw it "
              + "when none does. Needs the Manage Metadata Ingestion privilege.")
  public ResponseEntity<ClaimOutcome> unclaim(
      HttpServletRequest request, @RequestBody ConnectionRef connection) {
    OperationContext caller = session(request, "unclaimPlatformInstance");
    if (!mayManageClaims(caller)) {
      return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
    }
    Urn urn = connectionUrn(connection);
    if (urn == null) {
      return ResponseEntity.badRequest().build();
    }
    return ResponseEntity.ok(claimService.unclaim(caller, CLAIM_AUTHORIZER, urn));
  }

  @PostMapping(
      value = "/pipelines/{pipeline}/release",
      consumes = MediaType.APPLICATION_JSON_VALUE,
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Take a pipeline off platform instance claims, as its own run does when it stops "
              + "ingesting a connection. For a recipe deleted without a last run. Needs the Manage "
              + "Metadata Ingestion privilege and permission to update each connection.")
  public ResponseEntity<RunResult> releasePipeline(
      HttpServletRequest request,
      @PathVariable("pipeline") String pipeline,
      @RequestBody(required = false) PipelineRelease release) {
    OperationContext caller = session(request, "releasePlatformInstancePipeline");
    if (!mayManageClaims(caller)) {
      return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
    }
    if (pipeline == null || pipeline.isBlank()) {
      return ResponseEntity.badRequest().build();
    }
    List<Urn> connections = null;
    if (release != null && release.connections() != null) {
      connections = new ArrayList<>();
      for (String connection : release.connections()) {
        Urn urn = connectionUrn(new ConnectionRef(connection));
        if (urn == null) {
          return ResponseEntity.badRequest().build();
        }
        connections.add(urn);
      }
    }
    return ResponseEntity.ok(
        claimService.releasePipeline(caller, CLAIM_AUTHORIZER, pipeline, connections));
  }

  @PostMapping(
      value = "/aliases",
      consumes = MediaType.APPLICATION_JSON_VALUE,
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Make another address of a claimed server, such as a load balancer, resolve to that "
              + "server's claim. Needs the Manage Metadata Ingestion privilege.")
  public ResponseEntity<ClaimOutcome> addAlias(
      HttpServletRequest request, @RequestBody AliasRequest alias) {
    OperationContext caller = session(request, "addPlatformInstanceAlias");
    if (!mayManageClaims(caller)) {
      return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
    }
    Urn target = alias == null ? null : connectionUrn(new ConnectionRef(alias.aliasOf()));
    if (target == null
        || alias.platform() == null
        || alias.platform().isBlank()
        || alias.namespace() == null
        || alias.namespace().isBlank()) {
      return ResponseEntity.badRequest().build();
    }
    return ResponseEntity.ok(
        claimService.addAlias(
            caller, CLAIM_AUTHORIZER, platformUrn(alias.platform()), alias.namespace(), target));
  }

  @PostMapping(
      value = "/aliases/remove",
      consumes = MediaType.APPLICATION_JSON_VALUE,
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Remove an alias, so a recipe that reaches the address may claim it. Needs the Manage "
              + "Metadata Ingestion privilege.")
  public ResponseEntity<ClaimOutcome> removeAlias(
      HttpServletRequest request, @RequestBody ConnectionRef connection) {
    OperationContext caller = session(request, "removePlatformInstanceAlias");
    if (!mayManageClaims(caller)) {
      return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
    }
    Urn urn = connectionUrn(connection);
    if (urn == null) {
      return ResponseEntity.badRequest().build();
    }
    return ResponseEntity.ok(claimService.removeAlias(caller, CLAIM_AUTHORIZER, urn));
  }

  /**
   * A manual claim overrides what every recipe says, so it takes the privilege that manages the
   * recipes themselves: creating an ingestion source needs exactly Manage Metadata Ingestion.
   */
  private static boolean mayManageClaims(OperationContext caller) {
    return AuthUtil.isAPIAuthorizedEntityType(
        caller, ApiOperation.CREATE, INGESTION_SOURCE_ENTITY_NAME);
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

  private static boolean isWellFormed(@Nullable RunReport.ReportedClaim claim) {
    return claim != null
        && claim.platform() != null
        && !claim.platform().isBlank()
        && claim.namespace() != null
        && !claim.namespace().isBlank()
        && (claim.fingerprints() == null
            || claim.fingerprints().stream().allMatch(fingerprint -> fingerprint != null));
  }

  private static ClaimIntent toIntent(RunReport.ReportedClaim claim) {
    Urn platform = platformUrn(claim.platform());
    return new ClaimIntent(
        platform,
        claim.namespace(),
        claim.instance() == null || claim.instance().isBlank()
            ? null
            : Urn.createFromTuple("dataPlatformInstance", platform.toString(), claim.instance()),
        claim.env(),
        claim.fingerprints() == null ? List.of() : claim.fingerprints());
  }

  private static Urn platformUrn(String platform) {
    return Urn.createFromTuple("dataPlatform", platform);
  }

  /** The claims are read from the cache as the system, so this is the only check. */
  private ConnectionReadAccess.Readable readable(
      HttpServletRequest request, String action, List<Claim> claims) {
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
