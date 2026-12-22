package com.linkedin.metadata.connectionregistry;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.net.InetAddresses;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.slf4j.LoggerFactory;

/**
 * Connection keys shared by GMS and the Java clients. Python computes the same values in {@code
 * datahub.ingestion.connection_registry.namespace}; both are pinned by metadata-ingestion's {@code
 * namespace_test_vectors.json}, which {@code ConnectionKeysTest} reads. A rule changed here must
 * change there too, and in the vectors.
 */
public final class ConnectionKeys {

  /**
   * Version of the namespace normalization rules. A client whose normalizer reports another version
   * warns, because its keys may silently stop matching. Equals {@code normalizerVersion} in
   * metadata-ingestion's {@code connection_platforms.json}; {@code ConnectionKeysTest} checks it.
   */
  public static final int NORMALIZER_VERSION = 1;

  /**
   * The per-platform facts (scheme aliases, default ports, host-only and no-key platforms), read
   * from metadata-ingestion's {@code connection_platforms.json}, which the Python normalizer reads
   * too. li-utils copies it onto its classpath at build time. Only the algorithms are code.
   *
   * <p>Loaded on first use, not with this class: a missing or unreadable file must only stop keys
   * from being built. An error while loading the class would fail every caller, including a
   * converter that only wanted to try a registry lookup.
   */
  private static final class Platforms {
    static final PlatformData DATA = PlatformData.loadOrNull();
  }

  private static PlatformData platforms() {
    return Platforms.DATA;
  }

  private static final Set<String> SNOWFLAKE_CLOUDS = Set.of("aws", "gcp", "azure");

  // Every pattern spells out its characters, as the Python normalizer's do, so both read the same
  // digits, spaces and letters. CASE_INSENSITIVE without UNICODE_CASE folds ASCII only, as
  // Python's re.ASCII does. How an address is taken apart is AddressGrammar's; what follows is how
  // each platform's key is spelled.

  // arn:{partition}:{service}:{region}:{account}. Which services name a platform is arnPlatforms
  // in connection_platforms.json.
  private static final Pattern ARN =
      Pattern.compile(
          "^(?:arn:)?aws(?:-[a-z]+)*:([a-z0-9-]+):([^:]+):([0-9]+)", Pattern.CASE_INSENSITIVE);
  // {region}:{account id}, the key of a Glue catalog and of an Athena account. Athena's endpoint
  // names only the region, so its host key is shared by every account there.
  private static final Pattern AWS_REGION_ACCOUNT = Pattern.compile("^[a-z0-9-]+:[0-9]{12}$");
  private static final Pattern SNOWFLAKE_DOMAIN =
      Pattern.compile("\\.snowflakecomputing\\.(?:com|cn)$");

  /**
   * Spanner's OpenLineage namespace is {project}:{instance}; no port follows the colon. Both follow
   * GCP's id syntax, which also keeps a user:password pair from passing for one.
   */
  private static final Pattern SPANNER_AUTHORITY =
      Pattern.compile("[a-z][a-z0-9-]{4,28}[a-z0-9]:[a-z](?:[a-z0-9-]{0,62}[a-z0-9])?");

  /** Azure storage account names: 3 to 24 lowercase letters and digits. */
  private static final Pattern ABS_ACCOUNT = Pattern.compile("[a-z0-9]{3,24}");

  private ConnectionKeys() {}

  /**
   * A normalized connection key: one server, cluster or account. It names a whole platform
   * instance, so every database on the server shares it; dataset names already tell those databases
   * apart.
   */
  public record ConnectionKey(@Nonnull String platform, @Nonnull String namespace) {

    @Nonnull
    public String id() {
      return connectionId(platform, namespace);
    }
  }

  /** The connection entity id: lowercase hex SHA-256 of {@code platform|namespace}. */
  @Nonnull
  public static String connectionId(@Nonnull String platformId, @Nonnull String namespace) {
    return sha256Hex(platformId + "|" + namespace);
  }

  /** Lowercase hex SHA-256 of the UTF-8 bytes of {@code input}. */
  @Nonnull
  public static String sha256Hex(@Nonnull String input) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      return HexFormat.of().formatHex(digest.digest(input.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is not available", e);
    }
  }

  /**
   * The key for a connection, or null when there is nothing to key on. {@code raw} is an
   * OpenLineage namespace, a URL, or a bare host; {@code platform} is the DataHub platform when the
   * caller knows it (a bare host needs it).
   */
  @Nullable
  public static ConnectionKey connectionKey(@Nullable String raw, @Nullable String platform) {
    String namespace = normalizeNamespace(raw, platform);
    if (namespace == null) {
      return null;
    }
    String keyPlatform = namespace.substring(0, namespace.indexOf("://"));
    return new ConnectionKey(keyPlatform, namespace);
  }

  /** Returns {@code {platform}://{authority}} in canonical form, or null. */
  @Nullable
  public static String normalizeNamespace(@Nullable String raw, @Nullable String platform) {
    raw = raw == null ? "" : AddressGrammar.stripSpace(raw);
    if (raw.isEmpty() || platforms() == null) {
      return null;
    }
    // A blank platform names none, as in the Python normalizer.
    String hint =
        platform != null && !AddressGrammar.stripSpace(platform).isEmpty()
            ? platformId(platform)
            : null;

    Matcher arn = ARN.matcher(raw);
    if (arn.find()) {
      String service = AddressGrammar.asciiLower(arn.group(1));
      if (platforms().arnPlatforms().contains(service)) {
        // An ARN gets the same region and account check as glue://region:account.
        String authority = AddressGrammar.asciiLower(arn.group(2)) + ":" + arn.group(3);
        return AWS_REGION_ACCOUNT.matcher(authority).matches() ? service + "://" + authority : null;
      }
    }

    raw = AddressGrammar.stripJdbc(raw);

    if (AddressGrammar.startsWithIgnoreCase(raw, AddressGrammar.ORACLE_THIN_PREFIX)) {
      String oracle = hint != null ? hint : "oracle";
      String authority =
          normalizeAuthority(
              oracle,
              AddressGrammar.oracleThinAuthority(
                  raw.substring(AddressGrammar.ORACLE_THIN_PREFIX.length())));
      if (authority.isEmpty() || !isPlainAuthority(oracle, authority)) {
        return null;
      }
      return oracle + "://" + authority;
    }

    AddressGrammar.Scheme scheme;
    try {
      scheme = AddressGrammar.splitScheme(raw);
    } catch (AddressGrammar.UnreadableAddress e) {
      return null;
    }
    String schemePlatform = null;
    if (scheme.scheme() != null && !platforms().transportSchemes().contains(scheme.scheme())) {
      schemePlatform = platformId(scheme.scheme());
    }

    String resolved = hint != null ? hint : schemePlatform;
    if (resolved == null || platforms().noKeyPlatforms().contains(resolved)) {
      return null;
    }

    String authority;
    if (authorityKind(resolved) == AuthorityKind.AZURE_STORAGE_ACCOUNT) {
      // Azure storage writes {container}@{account}; elsewhere @ ends user:password.
      authority = AddressGrammar.absAuthority(scheme.rest());
    } else {
      try {
        authority = AddressGrammar.schemeAuthority(scheme.scheme(), scheme.rest());
      } catch (AddressGrammar.UnreadableAddress e) {
        authority = null;
      }
    }
    if (authority == null) {
      return null;
    }
    authority = normalizeAuthority(resolved, authority);
    if (authority.isEmpty() || !isPlainAuthority(resolved, authority)) {
      return null;
    }
    return resolved + "://" + authority;
  }

  /**
   * How a platform's authority is read and spelled: authorityKinds in connection_platforms.json.
   * Every platform it does not list is a server list.
   */
  private enum AuthorityKind {
    SERVERS("servers"),
    REGION_ACCOUNT("awsRegionAccount"),
    REGION_ACCOUNT_OR_SERVER("awsRegionAccountOrServer"),
    AZURE_STORAGE_ACCOUNT("azureStorageAccount"),
    SNOWFLAKE_ACCOUNT("snowflakeAccount"),
    GCP_PROJECT_INSTANCE("gcpProjectInstance");

    private final String jsonName;

    AuthorityKind(String jsonName) {
      this.jsonName = jsonName;
    }

    static AuthorityKind fromJson(String name) {
      for (AuthorityKind kind : values()) {
        if (kind.jsonName.equals(name)) {
          return kind;
        }
      }
      throw new IllegalStateException(
          "Unknown authority kind in connection_platforms.json: " + name);
    }
  }

  private static AuthorityKind authorityKind(String platform) {
    return platforms().authorityKinds().getOrDefault(platform, AuthorityKind.SERVERS);
  }

  private static boolean isPlainAuthority(String platform, String authority) {
    switch (authorityKind(platform)) {
      case GCP_PROJECT_INSTANCE:
        return SPANNER_AUTHORITY.matcher(authority).matches();
      case REGION_ACCOUNT:
        // {region}:{account id}: the twelve digits are an account, not a port.
        return AWS_REGION_ACCOUNT.matcher(authority).matches();
      case REGION_ACCOUNT_OR_SERVER:
        if (AWS_REGION_ACCOUNT.matcher(authority).matches()) {
          return true;
        }
        break;
      case SERVERS:
        // Checked as it is read, in normalizeServers.
        return true;
      default:
        break;
    }
    return servers(authority) != null;
  }

  /** {@code authority} read as a server list, or null when it is not one. */
  @Nullable
  private static List<AddressGrammar.Server> servers(String authority) {
    List<AddressGrammar.Server> servers = AddressGrammar.serverList(authority);
    return servers != null
            && servers.stream().allMatch(server -> server.port() == null || server.port() <= 65535)
        ? servers
        : null;
  }

  private static String platformId(String name) {
    name = AddressGrammar.asciiLower(AddressGrammar.stripSpace(name));
    if (name.startsWith("urn:li:dataplatform:")) {
      name = name.substring("urn:li:dataplatform:".length());
    }
    return platforms().schemeAliases().getOrDefault(name, name);
  }

  private static String normalizeAuthority(String platform, String authority) {
    authority = stripTrailing(AddressGrammar.asciiLower(AddressGrammar.stripSpace(authority)), '.');
    if (authority.isEmpty()) {
      return "";
    }

    switch (authorityKind(platform)) {
      case REGION_ACCOUNT:
        return AWS_REGION_ACCOUNT.matcher(authority).matches() ? authority : "";
      case REGION_ACCOUNT_OR_SERVER:
        if (AWS_REGION_ACCOUNT.matcher(authority).matches()) {
          return authority;
        }
        return normalizeServers(platform, authority);
      case AZURE_STORAGE_ACCOUNT:
        return normalizeAbsAccount(authority);
      case SNOWFLAKE_ACCOUNT:
        return normalizeSnowflakeHost(authority);
      case GCP_PROJECT_INSTANCE:
        return SPANNER_AUTHORITY.matcher(authority).matches() ? authority : "";
      default:
        return normalizeServers(platform, authority);
    }
  }

  private static String normalizeAbsAccount(String authority) {
    // The key is the storage account; the container is the dataset names' first segment.
    String host = authority.substring(authority.lastIndexOf('@') + 1);
    int dot = host.indexOf('.');
    String account = dot < 0 ? host : host.substring(0, dot);
    return ABS_ACCOUNT.matcher(account).matches() ? account : "";
  }

  private static String normalizeSnowflakeHost(String authority) {
    String host = hostOf(authority);
    host = SNOWFLAKE_DOMAIN.matcher(host).replaceFirst("");
    if (host.endsWith(".privatelink")) {
      host = host.substring(0, host.length() - ".privatelink".length());
    }
    return normalizeSnowflakeAccount(host);
  }

  /**
   * The canonical server list, or "" when {@code authority} is not one. A multi-host address names
   * one cluster whichever order its hosts are listed in.
   */
  private static String normalizeServers(String platform, String authority) {
    if (platforms().commaPortPlatforms().contains(platform)) {
      authority = AddressGrammar.colonPort(authority);
    }
    List<AddressGrammar.Server> servers = servers(authority);
    if (servers == null) {
      return "";
    }
    // Ordered by code point, as Python's sorted() orders strings.
    Set<String> entries = new TreeSet<>(ConnectionKeys::compareCodePoints);
    for (AddressGrammar.Server server : servers) {
      String name =
          canonicalHost(
              server.instance() == null ? server.host() : server.host() + "\\" + server.instance());
      Integer port = server.port();
      if (platforms().hostOnlyPlatforms().contains(platform)) {
        port = null;
      } else if (port == null) {
        port = platforms().defaultPorts().get(platform);
      }
      entries.add(port != null ? name + ":" + port : name);
    }
    return String.join(",", entries);
  }

  /**
   * A fully qualified name's trailing dot dropped, and an IPv6 literal in its RFC 5952 form, so
   * {@code [2001:DB8:0::1]} and {@code [2001:db8::1]} build one key. An IPv4-mapped address keeps
   * its spelling: platforms disagree on how to print it.
   */
  private static String canonicalHost(String host) {
    host = stripTrailing(host, '.');
    if (host.length() > 2 && host.startsWith("[") && host.endsWith("]")) {
      InetAddress ip;
      try {
        // Parses the literal only; it never resolves a name.
        ip = InetAddresses.forString(host.substring(1, host.length() - 1));
      } catch (IllegalArgumentException e) {
        return host;
      }
      // An IPv4-mapped literal parses to an Inet4Address.
      if (ip instanceof Inet6Address) {
        return "[" + InetAddresses.toAddrString(ip) + "]";
      }
    }
    return host;
  }

  /**
   * Canonical Snowflake account identifier, per Snowflake's addressing rules; see the Python
   * normalizer for the cases.
   */
  private static String normalizeSnowflakeAccount(String account) {
    String[] parts = account.split("\\.", -1);
    String locator = parts[0];
    List<String> rest = new ArrayList<>(Arrays.asList(parts).subList(1, parts.length));
    if (rest.isEmpty()) {
      return account.replace('_', '-');
    }
    if (rest.size() == 1 && !rest.get(0).contains("-")) {
      return (locator + "-" + rest.get(0)).replace('_', '-');
    }
    while (rest.size() >= 4
        && rest.subList(rest.size() - 2, rest.size())
            .equals(rest.subList(rest.size() - 4, rest.size() - 2))) {
      rest = new ArrayList<>(rest.subList(0, rest.size() - 2));
    }
    if (!SNOWFLAKE_CLOUDS.contains(rest.get(rest.size() - 1))) {
      rest.add("aws");
    }
    if (rest.equals(List.of("us-west-2", "aws"))) {
      return locator;
    }
    return locator + "." + String.join(".", rest);
  }

  // The host of a Snowflake host:port. It splits only when what follows the last colon is one to
  // five digits, as in Python's _split_host_port.
  private static String hostOf(String authority) {
    int colon = authority.lastIndexOf(':');
    return colon > 0 && isPort(authority.substring(colon + 1))
        ? authority.substring(0, colon)
        : authority;
  }

  private static boolean isPort(String value) {
    return value.length() <= 5 && AddressGrammar.isDigits(value);
  }

  private static int compareCodePoints(String a, String b) {
    int i = 0;
    int j = 0;
    while (i < a.length() && j < b.length()) {
      int ca = a.codePointAt(i);
      int cb = b.codePointAt(j);
      if (ca != cb) {
        return Integer.compare(ca, cb);
      }
      i += Character.charCount(ca);
      j += Character.charCount(cb);
    }
    return Boolean.compare(i < a.length(), j < b.length());
  }

  private static String stripTrailing(String value, char c) {
    int end = value.length();
    while (end > 0 && value.charAt(end - 1) == c) {
      end--;
    }
    return value.substring(0, end);
  }

  private record PlatformData(
      int normalizerVersion,
      Map<String, String> schemeAliases,
      Set<String> transportSchemes,
      Map<String, Integer> defaultPorts,
      Map<String, AuthorityKind> authorityKinds,
      Set<String> arnPlatforms,
      Set<String> hostOnlyPlatforms,
      Set<String> commaPortPlatforms,
      Set<String> noKeyPlatforms) {

    private static final String RESOURCE = "connection_platforms.json";

    @Nullable
    static PlatformData loadOrNull() {
      try {
        return load();
      } catch (RuntimeException | LinkageError e) {
        LoggerFactory.getLogger(ConnectionKeys.class)
            .error("Cannot load {}: no connection keys will be built", RESOURCE, e);
        return null;
      }
    }

    private static PlatformData load() {
      try (InputStream in = ConnectionKeys.class.getResourceAsStream(RESOURCE)) {
        if (in == null) {
          throw new IllegalStateException(RESOURCE + " is missing from the classpath");
        }
        JsonNode root = new ObjectMapper().readTree(in);
        Map<String, String> aliases = new HashMap<>();
        values(root, "schemeAliases")
            .fields()
            .forEachRemaining(e -> aliases.put(e.getKey(), e.getValue().asText()));
        Map<String, Integer> ports = new HashMap<>();
        values(root, "defaultPorts")
            .fields()
            .forEachRemaining(e -> ports.put(e.getKey(), e.getValue().asInt()));
        Map<String, AuthorityKind> kinds = new HashMap<>();
        values(root, "authorityKinds")
            .fields()
            .forEachRemaining(
                e -> kinds.put(e.getKey(), AuthorityKind.fromJson(e.getValue().asText())));
        return new PlatformData(
            root.get("normalizerVersion").asInt(),
            Map.copyOf(aliases),
            textSet(root, "transportSchemes"),
            Map.copyOf(ports),
            Map.copyOf(kinds),
            textSet(root, "arnPlatforms"),
            textSet(root, "hostOnlyPlatforms"),
            textSet(root, "commaPortPlatforms"),
            textSet(root, "noKeyPlatforms"));
      } catch (IOException e) {
        throw new UncheckedIOException("Cannot read " + RESOURCE, e);
      }
    }

    private static JsonNode values(JsonNode root, String section) {
      return root.get(section).get("values");
    }

    private static Set<String> textSet(JsonNode root, String section) {
      Set<String> result = new HashSet<>();
      values(root, section).forEach(value -> result.add(value.asText()));
      return Set.copyOf(result);
    }
  }
}
