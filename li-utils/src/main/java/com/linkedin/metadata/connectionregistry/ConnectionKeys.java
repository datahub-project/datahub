package com.linkedin.metadata.connectionregistry;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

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
   * metadata-ingestion's {@code connection_platforms.json}, which holds the per-platform data.
   */
  public static final int NORMALIZER_VERSION = 1;

  private static final Map<String, String> SCHEME_TO_PLATFORM =
      Map.ofEntries(
          Map.entry("awsathena", "athena"),
          Map.entry("sqlserver", "mssql"),
          Map.entry("postgresql", "postgres"),
          Map.entry("unitycatalog", "databricks"),
          Map.entry("gs", "gcs"),
          Map.entry("s3a", "s3"),
          Map.entry("s3n", "s3"),
          Map.entry("mariadb", "mysql"),
          Map.entry("abfs", "abs"),
          Map.entry("abfss", "abs"),
          Map.entry("wasb", "abs"),
          Map.entry("wasbs", "abs"));

  // Schemes that say how to reach a host but not what platform it is; the caller's platform
  // decides.
  private static final Set<String> TRANSPORT_SCHEMES = Set.of("http", "https", "tcp", "jdbc");

  private static final Map<String, Integer> DEFAULT_PORTS =
      Map.ofEntries(
          Map.entry("postgres", 5432),
          Map.entry("mysql", 3306),
          Map.entry("oracle", 1521),
          Map.entry("mssql", 1433),
          Map.entry("redshift", 5439),
          Map.entry("kafka", 9092),
          Map.entry("hive", 10000),
          Map.entry("trino", 8080),
          Map.entry("presto", 8080),
          Map.entry("clickhouse", 8123),
          Map.entry("teradata", 1025),
          Map.entry("vertica", 5433),
          Map.entry("db2", 50000),
          Map.entry("cassandra", 9042),
          Map.entry("milvus", 19530),
          Map.entry("oceanbase", 2881),
          Map.entry("hdfs", 8020),
          Map.entry("fabric-warehouse", 1433),
          Map.entry("cockroachdb", 26257),
          Map.entry("timescaledb", 5432),
          Map.entry("tidb", 4000),
          Map.entry("starrocks", 9030),
          Map.entry("doris", 9030),
          Map.entry("druid", 8082),
          Map.entry("crate", 4200));

  // BigQuery and Pub/Sub put the project in the dataset name and in-memory datasets have no
  // connection. Box, FileNet and SharePoint name the tenant in the path of a shared host.
  private static final Set<String> NO_KEY_PLATFORMS =
      Set.of("bigquery", "pubsub", "inmemory", "box", "filenet", "mssharepoint");

  private static final Set<String> HOST_ONLY_PLATFORMS =
      Set.of("snowflake", "databricks", "athena", "s3", "gcs");

  private static final Set<String> SNOWFLAKE_CLOUDS = Set.of("aws", "gcp", "azure");

  private static final Pattern GLUE_ARN =
      Pattern.compile("^(?:arn:)?aws:glue:([^:]+):(\\d+)", Pattern.CASE_INSENSITIVE);
  private static final Pattern GLUE_AUTHORITY = Pattern.compile("^[a-z0-9-]+:\\d{12}$");
  private static final Pattern REDSHIFT_ENDPOINT =
      Pattern.compile("^([^.]+)\\.[^.]+\\.([^.]+)\\.redshift(?:-serverless)?\\.amazonaws\\.com$");
  private static final Pattern SNOWFLAKE_DOMAIN =
      Pattern.compile("\\.snowflakecomputing\\.(?:com|cn)$");
  private static final Pattern AUTHORITY_END = Pattern.compile("[/?#;]");
  private static final Pattern QUERY_START = Pattern.compile("[?#;]");
  // Oracle's thin driver URL, jdbc:oracle:thin:..., has no :// before the address.
  private static final String ORACLE_THIN_PREFIX = "oracle:thin:";
  private static final Pattern ORACLE_THIN_HOST_PORT = Pattern.compile("([^:/?#;@]+)(?::(\\d+))?");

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
    if (raw.isEmpty()) {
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
      return authority.isEmpty() ? null : oracle + "://" + authority;
    }

    String schemePlatform = null;
    String rest = raw;
    int separator = raw.indexOf("://");
    if (separator >= 0) {
      String scheme = raw.substring(0, separator).toLowerCase(Locale.ROOT);
      rest = raw.substring(separator + 3);
      if (!TRANSPORT_SCHEMES.contains(scheme)) {
        schemePlatform = platformId(scheme);
      }
    }

    String resolved = hint != null ? hint : schemePlatform;
    if (resolved == null || NO_KEY_PLATFORMS.contains(resolved)) {
      return null;
    }

    if (!resolved.equals("abs")) {
      // Azure storage writes {container}@{account}; elsewhere @ ends user:password.
      rest = stripUserinfo(rest);
    }
    String authority = AUTHORITY_END.split(rest, 2)[0];
    authority = normalizeAuthority(resolved, authority);
    if (authority.isEmpty()) {
      return null;
    }
    return resolved + "://" + authority;
  }

  /**
   * Drops {@code user[:password]@} from the front of an address. The userinfo ends at the last
   * {@code @} before any query or parameters, not at the first {@code /}: passwords written
   * unencoded often contain {@code /}, and cutting there would keep part of them.
   */
  private static String stripUserinfo(String rest) {
    String head = QUERY_START.split(rest, 2)[0];
    return rest.substring(head.lastIndexOf('@') + 1);
  }

  /**
   * The host and port of an Oracle thin URL body: {@code [user/password]@host:port:SID} or {@code
   * [user/password]@//host[:port]/service}. A TNS descriptor ({@code @(DESCRIPTION=...)}) can list
   * several addresses, so it gets no key rather than one picked at random.
   */
  private static String oracleThinAuthority(String rest) {
    rest = stripUserinfo(rest);
    if (rest.startsWith("//")) {
      rest = rest.substring(2);
    }
    if (rest.startsWith("(")) {
      return "";
    }
    Matcher match = ORACLE_THIN_HOST_PORT.matcher(rest);
    if (!match.lookingAt()) {
      return "";
    }
    return match.group(2) != null ? match.group(1) + ":" + match.group(2) : match.group(1);
  }

  private static String platformId(String name) {
    name = name.strip().toLowerCase(Locale.ROOT);
    if (name.startsWith("urn:li:dataplatform:")) {
      name = name.substring("urn:li:dataplatform:".length());
    }
    return SCHEME_TO_PLATFORM.getOrDefault(name, name);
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
      return dot < 0 ? host : host.substring(0, dot);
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

    String host = hostOf(authority);
    Integer port = portOf(authority);

    if (platform.equals("redshift")) {
      Matcher match = REDSHIFT_ENDPOINT.matcher(host);
      if (match.matches()) {
        host = match.group(1) + "." + match.group(2);
      }
    }

    if (HOST_ONLY_PLATFORMS.contains(platform)) {
      return host;
    }

    if (port == null) {
      port = DEFAULT_PORTS.get(platform);
    }
    return port != null ? host + ":" + port : host;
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
}
