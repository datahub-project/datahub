package io.datahubproject.openapi.v3.controller;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;
import static com.linkedin.metadata.connectionregistry.ConnectionKeys.NORMALIZER_VERSION;

import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizerChain;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.metadata.authorization.ApiOperation;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ListResult;
import com.linkedin.metadata.query.ExtraInfo;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.openapi.exception.UnauthorizedException;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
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

  private static final int PAGE_SIZE = 1000;

  @Autowired private EntityService<?> entityService;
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
    Authentication authentication = AuthenticationContext.getAuthentication();
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(),
                    request,
                    "getPlatformInstanceSnapshot",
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

    // Claims are read as the system: the caller is authorized for the entity type above, and the
    // snapshot exposes only hashed keys.
    List<Entry> entries =
        loadEntries(entityService, systemOperationContext, parsePlatforms(platforms));
    Snapshot snapshot = buildSnapshot(entries);
    String etag = "\"" + snapshot.getVersion() + "\"";
    if (etag.equals(ifNoneMatch)) {
      return ResponseEntity.status(HttpStatus.NOT_MODIFIED).eTag(etag).build();
    }
    return ResponseEntity.ok().eTag(etag).body(snapshot);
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
  static List<Entry> loadEntries(
      @Nonnull EntityService<?> entityService,
      @Nonnull OperationContext opContext,
      @Nullable Set<String> platforms) {
    List<Entry> entries = new ArrayList<>();
    int start = 0;
    while (true) {
      ListResult<RecordTemplate> page =
          entityService.listLatestAspects(
              opContext,
              DATA_PLATFORM_CONNECTION_ENTITY_NAME,
              DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME,
              start,
              PAGE_SIZE);
      if (page.getValues() == null || page.getMetadata() == null) {
        break;
      }
      List<ExtraInfo> infos = page.getMetadata().getExtraInfos();
      // listLatestAspects reads rows as stored; a connection an operator soft-deleted must stop
      // resolving. RETIRED claims stay: a retired alias still resolves by design.
      Set<Urn> live =
          entityService.exists(
              opContext, infos.stream().map(ExtraInfo::getUrn).collect(Collectors.toSet()), false);
      for (int i = 0; i < page.getValues().size() && i < infos.size(); i++) {
        RecordTemplate value = page.getValues().get(i);
        Urn urn = infos.get(i).getUrn();
        if (value instanceof DataPlatformConnectionInfo info && live.contains(urn)) {
          Entry entry = toEntry(urn, info);
          if (platforms == null || platforms.contains(entry.getPlatform())) {
            entries.add(entry);
          }
        }
      }
      if (!page.isHasNext() || page.getNextStart() <= start) {
        break;
      }
      start = page.getNextStart();
    }
    return entries;
  }

  @VisibleForTesting
  static Entry toEntry(@Nonnull Urn connectionUrn, @Nonnull DataPlatformConnectionInfo info) {
    String instance = null;
    if (info.hasInstance()) {
      // urn:li:dataPlatformInstance:(urn:li:dataPlatform:<platform>,<instance id>)
      instance = info.getInstance().getEntityKey().get(1);
    }
    return Entry.builder()
        .platform(info.getPlatform().getId())
        .key(connectionUrn.getId())
        .instance(instance)
        .env(info.hasEnv() ? info.getEnv().name() : null)
        .build();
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
