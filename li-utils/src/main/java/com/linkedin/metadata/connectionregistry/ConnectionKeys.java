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
import java.util.Locale;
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

  private static final Pattern GLUE_ARN =
      Pattern.compile("^(?:arn:)?aws:glue:([^:]+):(\\d+)", Pattern.CASE_INSENSITIVE);
  private static final Pattern GLUE_AUTHORITY = Pattern.compile("^[a-z0-9-]+:\\d{12}$");
  private static final Pattern SNOWFLAKE_DOMAIN =
      Pattern.compile("\\.snowflakecomputing\\.(?:com|cn)$");
  private static final Pattern AUTHORITY_END = Pattern.compile("[/?#;]");
  private static final Pattern QUERY_START = Pattern.compile("[?#;]");
  // Oracle's thin driver URL, jdbc:oracle:thin:..., has no :// before the address.
  private static final String ORACLE_THIN_PREFIX = "oracle:thin:";
  private static final Pattern ORACLE_THIN_HOST_PORT = Pattern.compile("([^:/?#;@]+)(?::(\\d+))?");

  /**
   * A key is only ever a plain host[:port] list: host names (international ones too), IPv4,
   * bracketed IPv6, and an MSSQL named instance. Anything else is an address this class did not
   * take apart as intended (a driver's key-value host syntax, an unencoded password) and could
   * carry credentials, so it gets no key. URL syntax characters are what rule it out.
   */
  private static final String HOST_CHARS = "[^\\s@/?#;=()%&,:\\[\\]\\\\'\"<>{}|^`*+!$~]+";

  private static final String HOST =
      "(?:" + HOST_CHARS + "(?:\\\\" + HOST_CHARS + ")?|\\[[0-9a-f:.]+\\])";
  private static final Pattern PLAIN_AUTHORITY =
      Pattern.compile(
          HOST + "(?::[0-9]+)?(?:," + HOST + "(?::[0-9]+)?)*", Pattern.UNICODE_CHARACTER_CLASS);

  /**
   * Spanner's OpenLineage namespace is {project}:{instance}; no port follows the colon. Both follow
   * GCP's id syntax, which also keeps a user:password pair from passing for one.
   */
  private static final Pattern SPANNER_AUTHORITY =
      Pattern.compile("[a-z][a-z0-9-]{4,28}[a-z0-9]:[a-z](?:[a-z0-9-]{0,62}[a-z0-9])?");

  private static final Pattern PORT = Pattern.compile(":([0-9]+)(?=,|$)");

  /** Azure storage account names: 3 to 24 lowercase letters and digits. */
  private static final Pattern ABS_ACCOUNT = Pattern.compile("[a-z0-9]{3,24}");

  /**
   * A parameter whose value legitimately holds an @: a user name that is an email address, or a
   * Kerberos principal (principal=hive/_HOST@REALM). Only these keys explain an @ after the host;
   * any other could be an unencoded password that happens to hold "=".
   */
  private static final Pattern PARAM_VALUE_AT =
      Pattern.compile(
          "(?:^|[?&;,(/#])\\s*(?:user|username|uid|userid|principal|krbprincipal|kerberosprincipal)"
              + "\\s*=[^?&;,(#@]*@",
          Pattern.CASE_INSENSITIVE);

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
    raw = raw == null ? "" : raw.strip();
    if (raw.isEmpty() || platforms() == null) {
      return null;
    }
    String hint = platform != null ? platformId(platform) : null;

    Matcher glue = GLUE_ARN.matcher(raw);
    if (glue.find()) {
      return "glue://" + glue.group(1).toLowerCase(Locale.ROOT) + ":" + glue.group(2);
    }

    if (raw.toLowerCase(Locale.ROOT).startsWith("jdbc:")) {
      raw = raw.substring("jdbc:".length());
    }

    if (raw.toLowerCase(Locale.ROOT).startsWith(ORACLE_THIN_PREFIX)) {
      String oracle = hint != null ? hint : "oracle";
      String authority =
          normalizeAuthority(
              oracle, oracleThinAuthority(raw.substring(ORACLE_THIN_PREFIX.length())));
      if (authority.isEmpty() || !isPlainAuthority(oracle, authority)) {
        return null;
      }
      return oracle + "://" + authority;
    }

    String schemePlatform = null;
    String rest = raw;
    int separator = raw.indexOf("://");
    if (separator >= 0) {
      String scheme = raw.substring(0, separator).toLowerCase(Locale.ROOT);
      rest = raw.substring(separator + 3);
      if (!platforms().transportSchemes().contains(scheme)) {
        schemePlatform = platformId(scheme);
      }
    }

    String resolved = hint != null ? hint : schemePlatform;
    if (resolved == null || platforms().noKeyPlatforms().contains(resolved)) {
      return null;
    }

    boolean stripped = false;
    if (!resolved.equals("abs")) {
      // Azure storage writes {container}@{account}; elsewhere @ ends user:password.
      int cut = userinfoEnd(rest);
      stripped = cut > 0;
      rest = rest.substring(cut);
    }
    Matcher end = AUTHORITY_END.matcher(rest);
    String authority = rest;
    if (end.find()) {
      authority = rest.substring(0, end.start());
      if (unexplainedAt(rest.substring(end.start()), stripped)) {
        return null;
      }
    }
    authority = normalizeAuthority(resolved, authority);
    if (authority.isEmpty() || !isPlainAuthority(resolved, authority)) {
      return null;
    }
    return resolved + "://" + authority;
  }

  private static boolean isPlainAuthority(String platform, String authority) {
    if (platform.equals("spanner")) {
      return SPANNER_AUTHORITY.matcher(authority).matches();
    }
    if (platform.equals("glue")) {
      // {region}:{account id}: the twelve digits are an account, not a port.
      return GLUE_AUTHORITY.matcher(authority).matches();
    }
    if (!PLAIN_AUTHORITY.matcher(authority).matches()) {
      return false;
    }
    Matcher port = PORT.matcher(authority);
    while (port.find()) {
      String digits = port.group(1);
      if (digits.length() > 5 || Integer.parseInt(digits) > 65535) {
        return false;
      }
    }
    return true;
  }

  /**
   * Where {@code user[:password]@} at the front of an address ends, or 0. The userinfo ends at the
   * last {@code @} before any query or parameters, not at the first {@code /}: passwords written
   * unencoded often contain {@code /}, and cutting there would keep part of them.
   */
  private static int userinfoEnd(String rest) {
    String head = QUERY_START.split(rest, 2)[0];
    return head.lastIndexOf('@') + 1;
  }

  /**
   * Whether an {@code @} after the authority means the address was cut in the wrong place, as with
   * a password holding {@code @} and then {@code ?}, {@code #} or {@code ;} unencoded. The part
   * taken for the host would then be a piece of the password, so the address gets no key. Without
   * userinfo, an {@code @} in a parameter value ({@code user=me@corp.com}) is expected; after
   * userinfo, any further {@code @} is ambiguous. So is one in a query that starts right after the
   * host, where {@code user:1234?k=v@host} would otherwise pass for a host and port; JDBC
   * properties ({@code ;user=me@corp.com}) and queries after a path keep their {@code @}.
   */
  private static boolean unexplainedAt(String tail, boolean stripped) {
    long ats = tail.chars().filter(c -> c == '@').count();
    if (ats == 0) {
      return false;
    }
    if (stripped || tail.charAt(0) == '?' || tail.charAt(0) == '#') {
      return true;
    }
    return ats != PARAM_VALUE_AT.matcher(tail).results().count();
  }

  /**
   * The host and port of an Oracle thin URL body: {@code [user/password]@host:port:SID} or {@code
   * [user/password]@//host[:port]/service}. A TNS descriptor ({@code @(DESCRIPTION=...)}) can list
   * several addresses, so it gets no key rather than one picked at random. The driver requires the
   * {@code @} before the host; without one ahead of any parameters the body may be just {@code
   * user/password}, so it gets no key. The userinfo is cut as for any other address.
   */
  private static String oracleThinAuthority(String rest) {
    int cut = userinfoEnd(rest);
    if (cut == 0) {
      return "";
    }
    rest = rest.substring(cut);
    if (rest.startsWith("//")) {
      rest = rest.substring(2);
    }
    if (rest.startsWith("(")) {
      return "";
    }
    Matcher match = ORACLE_THIN_HOST_PORT.matcher(rest);
    if (!match.lookingAt() || unexplainedAt(rest.substring(match.end()), cut > 1)) {
      return "";
    }
    return match.group(2) != null ? match.group(1) + ":" + match.group(2) : match.group(1);
  }

  private static String platformId(String name) {
    name = name.strip().toLowerCase(Locale.ROOT);
    if (name.startsWith("urn:li:dataplatform:")) {
      name = name.substring("urn:li:dataplatform:".length());
    }
    return platforms().schemeAliases().getOrDefault(name, name);
  }

  private static String normalizeAuthority(String platform, String authority) {
    authority = stripTrailing(authority.strip().toLowerCase(Locale.ROOT), '.');
    if (authority.isEmpty()) {
      return "";
    }

    if (platform.equals("abs")) {
      // The key is the storage account; the container is the dataset names' first segment.
      String host = authority.substring(authority.lastIndexOf('@') + 1);
      int dot = host.indexOf('.');
      String account = dot < 0 ? host : host.substring(0, dot);
      return ABS_ACCOUNT.matcher(account).matches() ? account : "";
    }

    if (platform.equals("snowflake")) {
      String host = hostOf(authority);
      host = SNOWFLAKE_DOMAIN.matcher(host).replaceFirst("");
      if (host.endsWith(".privatelink")) {
        host = host.substring(0, host.length() - ".privatelink".length());
      }
      return normalizeSnowflakeAccount(host);
    }

    if (platform.equals("glue")) {
      return GLUE_AUTHORITY.matcher(authority).matches() ? authority : "";
    }

    // A multi-host address names one cluster whichever order its hosts are listed in.
    Set<String> entries = new TreeSet<>();
    for (String entry : authority.split(",", -1)) {
      String host = canonicalHost(hostOf(entry));
      if (platforms().hostOnlyPlatforms().contains(platform)) {
        entries.add(host);
        continue;
      }
      Integer port = portOf(entry);
      if (port == null) {
        port = platforms().defaultPorts().get(platform);
      }
      entries.add(port != null ? host + ":" + port : host);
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

  // host:port splits only when what follows the last colon is all digits, like Python's
  // rpartition + isdigit.
  private static String hostOf(String authority) {
    int colon = authority.lastIndexOf(':');
    return colon > 0 && isDigits(authority.substring(colon + 1))
        ? authority.substring(0, colon)
        : authority;
  }

  @Nullable
  private static Integer portOf(String authority) {
    int colon = authority.lastIndexOf(':');
    if (colon > 0 && isDigits(authority.substring(colon + 1))) {
      return Integer.parseInt(authority.substring(colon + 1));
    }
    return null;
  }

  private static boolean isDigits(String value) {
    return !value.isEmpty() && value.chars().allMatch(c -> c >= '0' && c <= '9');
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
      Set<String> hostOnlyPlatforms,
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
        return new PlatformData(
            root.get("normalizerVersion").asInt(),
            Map.copyOf(aliases),
            textSet(root, "transportSchemes"),
            Map.copyOf(ports),
            textSet(root, "hostOnlyPlatforms"),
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
