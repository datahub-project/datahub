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

  // Every pattern spells out its characters, as the Python normalizer's do, so both read the same
  // digits, spaces and letters. CASE_INSENSITIVE without UNICODE_CASE folds ASCII only, as
  // Python's re.ASCII does.

  /** Taken off the ends of an address, and allowed around a property name. */
  private static final String SPACE = " \\t\\n\\r\\x0B\\f";

  /** Never part of a host: controls, and every Unicode space. */
  private static final String NOT_HOST =
      "\\x00-\\x20\\x7F-\\xA0\\u1680\\u2000-\\u200A\\u2028\\u2029\\u202F\\u205F\\u3000\\uFEFF";

  /**
   * A scheme as RFC 3986 writes one. Anything else before a :// is part of the address, such as a
   * password or a query value (host?next=http://...) that holds ://.
   */
  private static final Pattern SCHEME = Pattern.compile("[A-Za-z][A-Za-z0-9+.\\-]*");

  private static final Pattern GLUE_ARN =
      Pattern.compile("^(?:arn:)?aws:glue:([^:]+):([0-9]+)", Pattern.CASE_INSENSITIVE);
  private static final Pattern GLUE_AUTHORITY = Pattern.compile("^[a-z0-9-]+:[0-9]{12}$");
  private static final Pattern SNOWFLAKE_DOMAIN =
      Pattern.compile("\\.snowflakecomputing\\.(?:com|cn)$");
  private static final Pattern AUTHORITY_END = Pattern.compile("[/?#;]");
  private static final Pattern QUERY_START = Pattern.compile("[?#;]");
  private static final Pattern URL_NETLOC_END = Pattern.compile("[/?#]");

  // SQL Server JDBC URLs, as the Python normalizer reads them. A property name is an identifier;
  // its value may be braced to hold a ;, with a } inside the braces written }}.
  private static final String PROPERTY_NAME =
      "[" + SPACE + "]*[A-Za-z][A-Za-z0-9_.]*[" + SPACE + "]*";
  // Written without an alternation inside the repeat: Java matches such a repeat recursively, so
  // a long braced value would overflow the stack.
  private static final String PROPERTY_VALUE = "(\\{[^}]*+(?:\\}\\}[^}]*+)*+\\}|[^;{}]*+)";
  private static final String PROPERTY = ";" + PROPERTY_NAME + "=" + PROPERTY_VALUE;
  private static final Pattern SQL_SERVER_SERVER_END = Pattern.compile(";");
  private static final Pattern JTDS_SERVER_END = Pattern.compile("[;/]");
  private static final Pattern SQL_SERVER_TAIL = Pattern.compile("(?:" + PROPERTY + ")*;?");
  private static final Pattern JTDS_TAIL =
      Pattern.compile("(?:/[^;/?#@]*)?(?:" + PROPERTY + ")*;?");
  private static final Pattern PROPERTY_PAIR =
      Pattern.compile(";(" + PROPERTY_NAME + ")=" + PROPERTY_VALUE);
  private static final Pattern SQL_SERVER_NAME =
      Pattern.compile(
          "(?<host>\\[[^\\]]*\\]|[^:\\\\\\[\\]]+)(?:\\\\(?<instance>[^:\\\\]+))?(?::(?<port>[0-9]+))?");
  private static final Pattern SQL_SERVER_BAD_SERVER = Pattern.compile("[@?#/" + NOT_HOST + "]");
  private static final Pattern SQL_SERVER_BAD_AUTHORITY =
      Pattern.compile("[@?#/" + NOT_HOST + ";{}]");
  // Oracle's thin driver URL, jdbc:oracle:thin:..., has no :// before the address.
  private static final String ORACLE_THIN_PREFIX = "oracle:thin:";
  private static final Pattern ORACLE_THIN_HOST_PORT =
      Pattern.compile("([^:/?#;@]+)(?::([0-9]+))?");

  /**
   * A key is only ever a plain host[:port] list: host names (international ones too), IPv4,
   * bracketed IPv6, and an MSSQL named instance. Anything else is an address this class did not
   * take apart as intended (a driver's key-value host syntax, an unencoded password) and could
   * carry credentials, so it gets no key. URL syntax characters are what rule it out.
   */
  private static final String HOST_CHARS =
      "[^" + NOT_HOST + "@/?#;=()%&,:\\[\\]\\\\'\"<>{}|^`*+!$~]+";

  private static final String HOST =
      "(?:" + HOST_CHARS + "(?:\\\\" + HOST_CHARS + ")?|\\[[0-9a-f:.]+\\])";
  private static final Pattern PLAIN_AUTHORITY =
      Pattern.compile(HOST + "(?::[0-9]{1,5})?(?:," + HOST + "(?::[0-9]{1,5})?)*");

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
          "(?:^|[?&;,(/#])["
              + SPACE
              + "]*(?:user|username|uid|userid|principal|krbprincipal|kerberosprincipal)["
              + SPACE
              + "]*=[^?&;,(#@]*@",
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
    raw = raw == null ? "" : stripSpace(raw);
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

    String scheme = null;
    String schemePlatform = null;
    String rest = raw;
    int separator = raw.indexOf("://");
    if (separator == 0) {
      return null;
    }
    if (separator > 0) {
      String prefix = raw.substring(0, separator);
      // jTDS's jtds:sqlserver is the one scheme with a colon left here: jdbc: and oracle:thin: are
      // taken off before.
      if (SCHEME.matcher(prefix).matches() || prefix.equalsIgnoreCase("jtds:sqlserver")) {
        scheme = prefix.toLowerCase(Locale.ROOT);
        rest = raw.substring(separator + 3);
        if (!platforms().transportSchemes().contains(scheme)) {
          schemePlatform = platformId(scheme);
        }
      }
    }

    String resolved = hint != null ? hint : schemePlatform;
    if (resolved == null || platforms().noKeyPlatforms().contains(resolved)) {
      return null;
    }

    String authority;
    if (resolved.equals("abs")) {
      // Azure storage writes {container}@{account}; elsewhere @ ends user:password.
      Matcher end = AUTHORITY_END.matcher(rest);
      authority = rest;
      if (end.find()) {
        authority = rest.substring(0, end.start());
        if (unexplainedAt(rest.substring(end.start()), false)) {
          return null;
        }
      }
    } else {
      authority = authority(scheme, rest);
      if (authority == null) {
        return null;
      }
    }
    authority = normalizeAuthority(resolved, authority);
    if (authority.isEmpty() || !isPlainAuthority(resolved, authority)) {
      return null;
    }
    return resolved + "://" + authority;
  }

  /**
   * The server an address names, with any user info taken off, or null when it cannot be read: as
   * the Python normalizer's {@code read_authority}, whose docstrings give the cases.
   */
  @Nullable
  private static String authority(@Nullable String scheme, String rest) {
    if ("sqlserver".equals(scheme) || "jtds:sqlserver".equals(scheme)) {
      return sqlServerAuthority("jtds:sqlserver".equals(scheme), rest);
    }
    int cut = userinfoEnd(rest);
    String after = rest.substring(cut);
    Matcher end = AUTHORITY_END.matcher(after);
    String authority = after;
    String tail = "";
    if (end.find()) {
      authority = after.substring(0, end.start());
      tail = after.substring(end.start());
    }
    if (unexplainedAt(tail, cut > 0)) {
      return null;
    }
    if (rest.indexOf('@') >= 0) {
      // A URL parser ends the server at the first /, ? or # and the user info at the last @ before
      // it; the cut above ends the user info at the last @ before ?, # or ;. Both must name one
      // host. Without a scheme, ; starts the properties, which a URL parser would not know.
      String second = urlHostname(scheme != null ? rest : rest.split(";", 2)[0]);
      if (second != null && !second.equals(hostOfAuthority(authority))) {
        return null;
      }
    }
    return authority;
  }

  /**
   * The host a URL parser reads from the part of a URL after {@code //}, lowercased; null when
   * there is none, or when the port it would read is not a number.
   */
  @Nullable
  private static String urlHostname(String rest) {
    String netloc = URL_NETLOC_END.split(rest, 2)[0];
    String host = netloc.substring(netloc.lastIndexOf('@') + 1);
    String port;
    if (host.startsWith("[")) {
      int close = host.indexOf(']');
      if (close == -1) {
        host = "";
        port = "";
      } else {
        port = host.substring(close + 1);
        host = host.substring(1, close);
        if (port.startsWith(":")) {
          port = port.substring(1);
        }
      }
    } else {
      int colon = host.indexOf(':');
      port = colon < 0 ? "" : host.substring(colon + 1);
      host = colon < 0 ? host : host.substring(0, colon);
    }
    if (!port.isEmpty() && !isDigits(port)) {
      return null;
    }
    host = host.toLowerCase(Locale.ROOT);
    return host.isEmpty() ? null : host;
  }

  private static String hostOfAuthority(String authority) {
    if (authority.startsWith("[")) {
      int close = authority.indexOf(']');
      // Like a Python slice [1:-1] when the bracket is unclosed.
      int stop = close == -1 ? Math.max(1, authority.length() - 1) : close;
      return authority.substring(1, stop).toLowerCase(Locale.ROOT);
    }
    if (authority.chars().filter(c -> c == ':').count() > 1) {
      return authority.toLowerCase(Locale.ROOT);
    }
    int colon = authority.indexOf(':');
    return (colon < 0 ? authority : authority.substring(0, colon)).toLowerCase(Locale.ROOT);
  }

  /**
   * The server of a SQL Server JDBC URL, by Microsoft's grammar ({@code
   * sqlserver://[serverName[\instanceName][:portNumber]][;property=value]...}) or jTDS's ({@code
   * jtds:sqlserver://server[:port][/database][;property=value]...}), with the {@code instanceName}
   * (jTDS {@code instance}), {@code portNumber} and, for an empty server, {@code serverName}
   * properties folded into {@code host\instance:port}. Null when it cannot be read.
   */
  @Nullable
  private static String sqlServerAuthority(boolean jtds, String rest) {
    Matcher end = (jtds ? JTDS_SERVER_END : SQL_SERVER_SERVER_END).matcher(rest);
    String authority = rest;
    String tail = "";
    if (end.find()) {
      authority = rest.substring(0, end.start());
      tail = rest.substring(end.start());
    }
    if (SQL_SERVER_BAD_SERVER.matcher(authority).find()
        || !(jtds ? JTDS_TAIL : SQL_SERVER_TAIL).matcher(tail).matches()) {
      return null;
    }
    Map<String, String> properties = new HashMap<>();
    Matcher pair = PROPERTY_PAIR.matcher(tail);
    while (pair.find()) {
      properties.put(stripSpace(pair.group(1)).toLowerCase(Locale.ROOT), unbrace(pair.group(2)));
    }
    if (authority.isEmpty()) {
      authority = firstNonEmpty(properties.get("servername"), properties.get("server"));
      if (authority == null) {
        return null;
      }
    }
    String instanceProperty =
        firstNonEmpty(properties.get("instancename"), properties.get("instance"));
    if (isIpv6(authority)) {
      authority = "[" + authority + "]";
    }
    Matcher name = SQL_SERVER_NAME.matcher(authority);
    if (!name.matches()) {
      return null;
    }
    String instance = firstNonEmpty(name.group("instance"), instanceProperty);
    if (instance != null && name.group("host").startsWith("[")) {
      // An IPv6 server with a named instance has no key; dropping the instance would name
      // another server.
      return null;
    }
    String port =
        firstNonEmpty(name.group("port"), properties.get("portnumber"), properties.get("port"));
    authority =
        name.group("host")
            + (instance != null ? "\\" + instance : "")
            + (port != null ? ":" + port : "");
    return SQL_SERVER_BAD_AUTHORITY.matcher(authority).find() ? null : authority;
  }

  private static String unbrace(String value) {
    if (value.length() >= 2 && value.startsWith("{") && value.endsWith("}")) {
      return value.substring(1, value.length() - 1).replace("}}", "}");
    }
    return value;
  }

  @Nullable
  private static String firstNonEmpty(String... values) {
    for (String value : values) {
      if (value != null && !value.isEmpty()) {
        return value;
      }
    }
    return null;
  }

  private static boolean isIpv6(String text) {
    if (text.indexOf(':') < 0) {
      return false;
    }
    try {
      // Parses the literal only; it never resolves a name.
      InetAddresses.forString(text);
      return true;
    } catch (IllegalArgumentException e) {
      return false;
    }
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
    name = stripSpace(name).toLowerCase(Locale.ROOT);
    if (name.startsWith("urn:li:dataplatform:")) {
      name = name.substring("urn:li:dataplatform:".length());
    }
    return platforms().schemeAliases().getOrDefault(name, name);
  }

  private static String normalizeAuthority(String platform, String authority) {
    authority = stripTrailing(stripSpace(authority).toLowerCase(Locale.ROOT), '.');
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
    // Ordered by code point, as Python's sorted() orders strings.
    Set<String> entries = new TreeSet<>(ConnectionKeys::compareCodePoints);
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

  // host:port splits only when what follows the last colon is one to five digits, as in Python's
  // _split_host_port.
  private static String hostOf(String authority) {
    int colon = authority.lastIndexOf(':');
    return colon > 0 && isPort(authority.substring(colon + 1))
        ? authority.substring(0, colon)
        : authority;
  }

  @Nullable
  private static Integer portOf(String authority) {
    int colon = authority.lastIndexOf(':');
    if (colon > 0 && isPort(authority.substring(colon + 1))) {
      return Integer.parseInt(authority.substring(colon + 1));
    }
    return null;
  }

  private static boolean isPort(String value) {
    return value.length() <= 5 && isDigits(value);
  }

  /** Strips the ASCII spaces Python's normalizer strips; String.strip() takes off others too. */
  private static String stripSpace(String value) {
    int start = 0;
    int end = value.length();
    while (start < end && SPACE_CHARS.indexOf(value.charAt(start)) >= 0) {
      start++;
    }
    while (end > start && SPACE_CHARS.indexOf(value.charAt(end - 1)) >= 0) {
      end--;
    }
    return value.substring(start, end);
  }

  private static final String SPACE_CHARS = " \t\n\r\u000B\f";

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
