package com.linkedin.metadata.connectionregistry;

import com.google.common.net.InetAddresses;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The grammar of the connection addresses the registry reads, and its parser: a port of
 * metadata-ingestion's {@code datahub.ingestion.connection_registry.address_grammar}, whose module
 * docstring gives the grammar. Each production has one method of the same name there and here.
 * Change both together; {@code namespace_test_vectors.json} pins them to each other.
 *
 * <p>User info is the one part the grammars cannot delimit: drivers end it at the last {@code @}
 * before the query or properties, a URL parser at the last {@code @} before the first {@code /},
 * and a password written with an unencoded {@code @} was meant to end at another. Each place user
 * info could end is a reading, and an address gets a server only when every reading that names a
 * host names the same one. Nothing here puts an address into a message: an address can carry
 * credentials.
 */
final class AddressGrammar {

  static final String JDBC_PREFIX = "jdbc:";
  static final String ORACLE_THIN_PREFIX = "oracle:thin:";
  private static final String JTDS_SCHEME = "jtds:sqlserver";
  private static final String SQL_SERVER_SCHEME = "sqlserver";

  /** Taken off the ends of an address, and allowed around a property or parameter name. */
  private static final String SPACE = " \t\n\r\u000B\f";

  /** URL and connection-string syntax, never part of a host name. */
  private static final String HOST_SYNTAX = "@/?#;=()%&,:[]\\'\"<>{}|^`*+!$~";

  private static final String IPV6_CHARS = "0123456789abcdef:.";
  private static final String AUTHORITY_END = "/?#;";
  private static final String QUERY_START = "?#;";
  private static final String URL_NETLOC_END = "/?#";

  /** Where a parameter starts, in a query, a path or JDBC properties. */
  private static final String PARAMETER_START = "?&;,(/#";

  /** Ends an identity parameter's value. */
  private static final String PARAMETER_VALUE_END = "?&;,(#@";

  /**
   * Parameters whose value legitimately holds an @: a user name that is an email address, or a
   * Kerberos principal. Any other could be an unencoded password that holds "=".
   */
  private static final Set<String> IDENTITY_PARAMETERS =
      Set.of("user", "username", "uid", "userid", "principal", "krbprincipal", "kerberosprincipal");

  private static final String ORACLE_HOST_END = ":/?#;@";

  private AddressGrammar() {}

  /**
   * One {@code server} of a {@code server-list}. {@code instance} is a SQL Server named instance,
   * written {@code host\\instance}.
   */
  record Server(@Nonnull String host, @Nullable String instance, @Nullable Integer port) {}

  /** One way to split {@code body} into user info, authority and tail. */
  record Reading(int userInfoEnd, @Nonnull String authority, @Nonnull String tail) {
    boolean hasUserInfo() {
      return userInfoEnd > 0;
    }
  }

  /** An address whose server cannot be read. */
  static final class UnreadableAddress extends Exception {
    UnreadableAddress(String message) {
      super(message, null, false, false);
    }
  }

  // --- server-list ------------------------------------------------------------------------------

  /** Never part of a host: controls, and every Unicode space. */
  static boolean isNotHost(char c) {
    return c <= 0x20
        || (c >= 0x7F && c <= 0xA0)
        || c == '\u1680'
        || (c >= '\u2000' && c <= '\u200a')
        || c == '\u2028'
        || c == '\u2029'
        || c == '\u202f'
        || c == '\u205f'
        || c == '\u3000'
        || c == '\ufeff';
  }

  private static int nameEnd(String text, int start) {
    int i = start;
    while (i < text.length()
        && !isNotHost(text.charAt(i))
        && HOST_SYNTAX.indexOf(text.charAt(i)) < 0) {
      i++;
    }
    return i;
  }

  private static int hostEnd(String text, int start) {
    if (start < text.length() && text.charAt(start) == '[') {
      int i = start + 1;
      while (i < text.length() && IPV6_CHARS.indexOf(text.charAt(i)) >= 0) {
        i++;
      }
      if (i == start + 1 || i >= text.length() || text.charAt(i) != ']') {
        return -1;
      }
      return i + 1;
    }
    int end = nameEnd(text, start);
    if (end == start) {
      return -1;
    }
    if (end < text.length() && text.charAt(end) == '\\') {
      int instanceEnd = nameEnd(text, end + 1);
      if (instanceEnd > end + 1) {
        return instanceEnd;
      }
    }
    return end;
  }

  /**
   * SQL Server's {@code host,port} spelled {@code host:port}; anything else as it is. Only for a
   * server known to be SQL Server's: elsewhere {@code host,port} is a list of two.
   */
  @Nonnull
  static String colonPort(@Nonnull String authority) {
    int comma = authority.indexOf(',');
    if (comma < 0) {
      return authority;
    }
    String host = authority.substring(0, comma);
    String port = authority.substring(comma + 1);
    if (port.isEmpty() || port.length() > 5 || !port.chars().allMatch(c -> c >= '0' && c <= '9')) {
      return authority;
    }
    String afterAddress = host.startsWith("[") ? host.substring(host.lastIndexOf(']') + 1) : host;
    return afterAddress.indexOf(':') >= 0 ? authority : host + ":" + port;
  }

  /** {@code text} read as a {@code server-list}, or null when it is not one. */
  @Nullable
  static List<Server> serverList(String text) {
    List<Server> servers = new ArrayList<>();
    int i = 0;
    while (true) {
      int hostEnd = hostEnd(text, i);
      if (hostEnd == -1) {
        return null;
      }
      Integer port = null;
      int j = hostEnd;
      if (j < text.length() && text.charAt(j) == ':') {
        int k = j + 1;
        while (k < text.length() && isDigit(text.charAt(k)) && k - j <= 5) {
          k++;
        }
        if (k == j + 1) {
          return null;
        }
        port = Integer.parseInt(text.substring(j + 1, k));
        j = k;
      }
      String name = text.substring(i, hostEnd);
      int backslash = name.indexOf('\\');
      servers.add(
          backslash < 0
              ? new Server(name, null, port)
              : new Server(name.substring(0, backslash), name.substring(backslash + 1), port));
      if (j == text.length()) {
        return servers;
      }
      if (text.charAt(j) != ',') {
        return null;
      }
      i = j + 1;
    }
  }

  /**
   * An IPv6 literal, with or without a {@code %zone} suffix, as Python's {@code ipaddress} reads
   * one: ASCII hex digits only (Guava's parser takes any Unicode digit), and a zone that is not
   * empty and holds no further {@code %}.
   */
  static boolean isIpv6(String text) {
    int percent = text.indexOf('%');
    String address = percent < 0 ? text : text.substring(0, percent);
    if (percent >= 0 && (percent == text.length() - 1 || text.indexOf('%', percent + 1) >= 0)) {
      return false;
    }
    if (address.indexOf(':') < 0) {
      return false;
    }
    for (int i = 0; i < address.length(); i++) {
      char c = address.charAt(i);
      if (!isDigit(c) && "abcdefABCDEF:.".indexOf(c) < 0) {
        return false;
      }
    }
    try {
      // Parses the literal only; it never resolves a name.
      InetAddresses.forString(address);
      return true;
    } catch (IllegalArgumentException e) {
      return false;
    }
  }

  // --- scheme -----------------------------------------------------------------------------------

  /** The {@code scheme} of an address and what follows its {@code ://}. */
  record Scheme(@Nullable String scheme, @Nonnull String rest) {}

  /**
   * The {@code scheme}, lowercased, and what follows its {@code ://}; no scheme when the part
   * before the first {@code ://} is not one (a password or a query value that holds {@code ://}).
   */
  static Scheme splitScheme(String text) throws UnreadableAddress {
    int sep = text.indexOf("://");
    if (sep == -1) {
      return new Scheme(null, text);
    }
    String prefix = text.substring(0, sep);
    if (prefix.isEmpty()) {
      throw new UnreadableAddress("an address with an empty scheme");
    }
    // Not equalsIgnoreCase: it folds characters such as U+017F to "s", which Python's
    // lower() does not.
    if (isRfc3986Scheme(prefix) || asciiLower(prefix).equals(JTDS_SCHEME)) {
      return new Scheme(asciiLower(prefix), text.substring(sep + 3));
    }
    return new Scheme(null, text);
  }

  private static boolean isRfc3986Scheme(String text) {
    if (!isAlpha(text.charAt(0))) {
      return false;
    }
    for (int i = 1; i < text.length(); i++) {
      char c = text.charAt(i);
      if (!isAlpha(c) && !isDigit(c) && c != '+' && c != '-' && c != '.') {
        return false;
      }
    }
    return true;
  }

  // --- body -------------------------------------------------------------------------------------

  private static int firstOf(String text, String chars, int start) {
    for (int i = start; i < text.length(); i++) {
      if (chars.indexOf(text.charAt(i)) >= 0) {
        return i;
      }
    }
    return text.length();
  }

  /**
   * The reading drivers use: user info ends at the last {@code @} before the query or properties,
   * not at the first {@code /}: passwords written unencoded often hold {@code /}.
   */
  static Reading driverReading(String body) {
    int headEnd = firstOf(body, QUERY_START, 0);
    int userInfoEnd = headEnd == 0 ? 0 : body.lastIndexOf('@', headEnd - 1) + 1;
    int authorityEnd = firstOf(body, AUTHORITY_END, userInfoEnd);
    return new Reading(
        userInfoEnd, body.substring(userInfoEnd, authorityEnd), body.substring(authorityEnd));
  }

  /**
   * Every place user info could end, as the position the rest starts at: none at all, and after
   * each {@code @} before the query or properties (where drivers stop) or before the first {@code
   * netlocEnd} character (where a URL parser stops).
   */
  static List<Integer> userInfoEnds(String body, String netlocEnd) {
    int headEnd = Math.max(firstOf(body, QUERY_START, 0), firstOf(body, netlocEnd, 0));
    List<Integer> ends = new ArrayList<>();
    ends.add(0);
    for (int i = 0; i < headEnd; i++) {
      if (body.charAt(i) == '@') {
        ends.add(i + 1);
      }
    }
    return ends;
  }

  /** One entry of a comma-separated host list: the host lowercased in ASCII, the port or null. */
  record ListedServer(String host, @Nullable String port) {}

  /**
   * One entry of a comma-separated host list as host and port. Null when its port is not a number,
   * as in the {@code user:password} a list entry can also be; an empty host stays empty.
   */
  @Nullable
  static ListedServer listedServer(String text) {
    String host;
    String port;
    if (text.startsWith("[")) {
      int close = text.indexOf(']');
      if (close == -1) {
        return null;
      }
      host = text.substring(1, close);
      port = text.substring(close + 1);
      if (port.startsWith(":")) {
        port = port.substring(1);
      }
    } else {
      int colon = text.indexOf(':');
      host = colon < 0 ? text : text.substring(0, colon);
      port = colon < 0 ? "" : text.substring(colon + 1);
    }
    if (!port.isEmpty() && !isDigits(port)) {
      return null;
    }
    return new ListedServer(asciiLower(host), port.isEmpty() ? null : port);
  }

  /**
   * Lowercases ASCII letters only: DNS and SQL Server fold no further, and full Unicode folding
   * differs between Python and Java versions.
   */
  static String asciiLower(String text) {
    StringBuilder out = new StringBuilder(text.length());
    for (int i = 0; i < text.length(); i++) {
      char c = text.charAt(i);
      out.append(c >= 'A' && c <= 'Z' ? (char) (c + ('a' - 'A')) : c);
    }
    return out.toString();
  }

  private static List<ListedServer> listedServers(String text) {
    List<ListedServer> servers = new ArrayList<>();
    for (String entry : text.split(",", -1)) {
      servers.add(listedServer(entry));
    }
    return servers;
  }

  /**
   * Positions in {@code tail} of each {@code @} that is part of an identity parameter's value: a
   * {@code name = value} that starts at a parameter delimiter (or at the start), whose name is an
   * identity parameter, and whose value runs to that {@code @}.
   */
  static Set<Integer> identityParameterAts(String tail) {
    // Where each value would end, found once: a value scanned from every start would make
    // "/user=/user=...@" quadratic.
    int[] valueEnd = new int[tail.length() + 1];
    valueEnd[tail.length()] = tail.length();
    for (int k = tail.length() - 1; k >= 0; k--) {
      valueEnd[k] = PARAMETER_VALUE_END.indexOf(tail.charAt(k)) >= 0 ? k : valueEnd[k + 1];
    }
    Set<Integer> ats = new HashSet<>();
    for (int start = -1; start < tail.length(); start++) {
      if (start >= 0 && PARAMETER_START.indexOf(tail.charAt(start)) < 0) {
        continue;
      }
      int i = skipSpace(tail, start + 1);
      int nameStart = i;
      while (i < tail.length() && isAlpha(tail.charAt(i))) {
        i++;
      }
      if (!IDENTITY_PARAMETERS.contains(asciiLower(tail.substring(nameStart, i)))) {
        continue;
      }
      i = skipSpace(tail, i);
      if (i >= tail.length() || tail.charAt(i) != '=') {
        continue;
      }
      i = valueEnd[i + 1];
      if (i < tail.length() && tail.charAt(i) == '@') {
        ats.add(i);
      }
    }
    return ats;
  }

  /**
   * Whether an {@code @} in {@code tail}, what follows the authority, could end user info, making
   * the host a piece of it. After user info any further {@code @} could. So could one in a query
   * that starts right after the host. Otherwise an {@code @} the parse places in an identity
   * parameter's value is the parameter's.
   */
  static boolean tailNamesAnotherServer(String tail, boolean afterUserInfo) {
    if (tail.indexOf('@') < 0) {
      return false;
    }
    if (afterUserInfo || tail.charAt(0) == '?' || tail.charAt(0) == '#') {
      return true;
    }
    Set<Integer> explained = identityParameterAts(tail);
    for (int i = 0; i < tail.length(); i++) {
      if (tail.charAt(i) == '@' && !explained.contains(i)) {
        return true;
      }
    }
    return false;
  }

  /**
   * The authority of a {@code uri} or {@code bare} address, the server the driver reading names,
   * once no other reading names another: every place user info could end is a reading, and every
   * reading that names a server must name the driver reading's, port and every listed host
   * included.
   */
  static String uriAuthority(@Nullable String scheme, String body) throws UnreadableAddress {
    Reading reading = driverReading(body);
    if (body.indexOf('@') < 0) {
      return reading.authority();
    }
    if (tailNamesAnotherServer(reading.tail(), reading.hasUserInfo())) {
      throw new UnreadableAddress("an @ after the host in an address");
    }
    List<ListedServer> servers = listedServers(reading.authority());
    // Without a scheme, ; starts the properties, which a URL parser would not know.
    String endChars = scheme != null ? URL_NETLOC_END : AUTHORITY_END;
    // Each scan stops at the next @ too, so the readings take one pass in all.
    String scanEnd = endChars + "@";
    for (int start : userInfoEnds(body, endChars)) {
      int end = firstOf(body, scanEnd, start);
      List<ListedServer> named = listedServers(body.substring(start, end));
      if (end < body.length() && body.charAt(end) == '@') {
        // User info runs on to a later @: that is another reading. The hosts listed before it
        // still name servers here: libpq ends user info at the first @ and connects to h1 in
        // user:pw@h1,x@h2. Each must be the one server the driver reading names.
        for (ListedServer server : named.subList(0, named.size() - 1)) {
          if (server != null && !List.of(server).equals(servers)) {
            throw new UnreadableAddress("user info and host cannot be told apart");
          }
        }
      } else if (named.stream().anyMatch(Objects::nonNull) && !named.equals(servers)) {
        // Host and port both count, and a list is one server only as a whole: h1:5432 and
        // h1:6432 are two, and an empty host is the driver's default.
        throw new UnreadableAddress("user info and host cannot be told apart");
      }
    }
    return reading.authority();
  }

  /**
   * The authority of an Azure storage address, {@code container@account.host}: there the {@code @}
   * is part of the authority. Null when an {@code @} in the tail could end user info instead.
   */
  @Nullable
  static String absAuthority(String body) {
    int end = firstOf(body, AUTHORITY_END, 0);
    return tailNamesAnotherServer(body.substring(end), false) ? null : body.substring(0, end);
  }

  // --- sql-server -------------------------------------------------------------------------------

  /** The end of the {@code braced} value at {@code start} (a {@code {}), or -1. */
  private static int bracedEnd(String text, int start) {
    int i = start + 1;
    while (true) {
      while (i < text.length() && text.charAt(i) != '}') {
        i++;
      }
      if (i + 1 < text.length() && text.charAt(i + 1) == '}') {
        i += 2;
        continue;
      }
      return i < text.length() ? i + 1 : -1;
    }
  }

  /**
   * {@code *( ";" property ) [ ";" ]} from {@code start} to the end of {@code text}, by name
   * lowercased (a later one wins, as for the driver); null when {@code text} is not that.
   */
  @Nullable
  private static Map<String, String> properties(String text, int start) {
    Map<String, String> properties = new HashMap<>();
    int i = start;
    while (i < text.length()) {
      if (text.charAt(i) != ';') {
        return null;
      }
      i++;
      if (i == text.length()) {
        return properties;
      }
      int j = skipSpace(text, i);
      if (j >= text.length() || !isAlpha(text.charAt(j))) {
        return null;
      }
      while (j < text.length() && isPropertyNameChar(text.charAt(j))) {
        j++;
      }
      j = skipSpace(text, j);
      if (j >= text.length() || text.charAt(j) != '=') {
        return null;
      }
      String name = stripSpace(text.substring(i, j));
      j++;
      int end;
      String value;
      if (j < text.length() && text.charAt(j) == '{') {
        end = bracedEnd(text, j);
        if (end == -1) {
          return null;
        }
        value = text.substring(j + 1, end - 1).replace("}}", "}");
      } else {
        end = firstOf(text, ";{}", j);
        if (end < text.length() && text.charAt(end) != ';') {
          return null;
        }
        value = text.substring(j, end);
      }
      properties.put(asciiLower(name), value);
      i = end;
    }
    return properties;
  }

  /**
   * The server of a {@code sql-server} address, with the instance and port its properties name
   * folded in: {@code host\instance:port}. Properties that name another server, instance or port
   * than the URL does make the address unreadable. Neither grammar has user info, so an {@code @}
   * before the properties is malformed; one in a property value is ordinary.
   */
  static String sqlServerAuthority(boolean jtds, String body) throws UnreadableAddress {
    int serverEnd = firstOf(body, jtds ? ";/" : ";", 0);
    String server = body.substring(0, serverEnd);
    if (hasAnyOrNotHost(server, "@?#/")) {
      throw new UnreadableAddress("malformed server in a SQL Server address");
    }
    int propertiesStart = serverEnd;
    if (jtds && serverEnd < body.length() && body.charAt(serverEnd) == '/') {
      // [ "/" database ]
      propertiesStart = firstOf(body, ";/?#@", serverEnd + 1);
    }
    Map<String, String> properties = properties(body, propertiesStart);
    if (properties == null) {
      throw new UnreadableAddress("malformed properties in a SQL Server address");
    }
    // Each setting can be spelled several ways. A spelling the driver reads names the server it
    // connects to; one it ignores must agree with that, or the address names something it does
    // not connect to.
    Set<String> reads = jtds ? JTDS_PROPERTIES_READ : MICROSOFT_PROPERTIES_READ;
    List<String[]> servers = new ArrayList<>();
    List<Boolean> serverRead = new ArrayList<>();
    String[][] serverSpellings = {
      {server, "true"},
      {properties.get("servername"), String.valueOf(reads.contains("servername"))},
      {properties.get("server"), String.valueOf(reads.contains("server"))},
    };
    for (String[] spelling : serverSpellings) {
      String text = spelling[0];
      if (text != null && !text.isEmpty()) {
        servers.add(serverName(isIpv6(text) ? "[" + text + "]" : text));
        serverRead.add(Boolean.parseBoolean(spelling[1]));
      }
    }
    if (servers.isEmpty()) {
      throw new UnreadableAddress("no server in a SQL Server address");
    }
    if (jtds && servers.stream().anyMatch(parts -> parts[1] != null)) {
      // jTDS takes host\instance for a host name: it reads only the instance property.
      throw new UnreadableAddress("a jTDS server name with an instance");
    }
    List<Spelling> hosts = new ArrayList<>();
    List<Spelling> instances = new ArrayList<>();
    List<Spelling> ports = new ArrayList<>();
    for (int i = 0; i < servers.size(); i++) {
      hosts.add(new Spelling(servers.get(i)[0], serverRead.get(i)));
      instances.add(new Spelling(servers.get(i)[1], serverRead.get(i)));
      ports.add(new Spelling(servers.get(i)[2], serverRead.get(i)));
    }
    for (String name : List.of("instancename", "instance")) {
      instances.add(new Spelling(properties.get(name), reads.contains(name)));
    }
    for (String name : List.of("portnumber", "port")) {
      ports.add(new Spelling(properties.get(name), reads.contains(name)));
    }
    String host = setting("server", hosts);
    String instance = setting("instance", instances);
    if (instance != null && host.startsWith("[")) {
      // Dropping the instance would name another server.
      throw new UnreadableAddress("named instance on an IPv6 server");
    }
    String port = setting("port", ports);
    String authority =
        host + (instance != null ? "\\" + instance : "") + (port != null ? ":" + port : "");
    if (hasAnyOrNotHost(authority, "@?#/;{}")) {
      throw new UnreadableAddress("malformed server in a SQL Server address");
    }
    return authority;
  }

  /**
   * The server, instance and port properties each driver reads. The Microsoft driver takes server
   * and port as synonyms of serverName and portNumber; jTDS upper-cases a name and knows only
   * SERVERNAME, PORTNUMBER and INSTANCE.
   */
  private static final Set<String> MICROSOFT_PROPERTIES_READ =
      Set.of("servername", "server", "instancename", "portnumber", "port");

  private static final Set<String> JTDS_PROPERTIES_READ =
      Set.of("servername", "portnumber", "instance");

  /** One way a setting is written, and whether the driver reads it. */
  private record Spelling(@Nullable String value, boolean read) {}

  /**
   * The value the driver uses for one setting, or null when no spelling it reads is set.
   *
   * @throws UnreadableAddress when two spellings disagree, or one the driver ignores names another
   *     value than it uses
   */
  @Nullable
  private static String setting(String name, List<Spelling> spellings) throws UnreadableAddress {
    String used = null;
    for (boolean readPass : new boolean[] {true, false}) {
      for (Spelling spelling : spellings) {
        String value = spelling.value();
        if (spelling.read() != readPass || value == null || value.isEmpty()) {
          continue;
        }
        if (used == null && spelling.read()) {
          used = value;
        } else if (used == null) {
          throw new UnreadableAddress("the SQL Server driver ignores this " + name + " property");
        } else if (!asciiLower(used).equals(asciiLower(value))) {
          throw new UnreadableAddress("conflicting " + name + " in a SQL Server address");
        }
      }
    }
    return used;
  }

  /** {@code server-name} read as host, instance and port; instance and port may be null. */
  private static String[] serverName(String text) throws UnreadableAddress {
    int hostEnd;
    if (text.startsWith("[")) {
      int close = text.indexOf(']');
      if (close == -1) {
        throw new UnreadableAddress("malformed server in a SQL Server address");
      }
      hostEnd = close + 1;
    } else {
      hostEnd = firstOf(text, ":\\[]", 0);
      if (hostEnd == 0) {
        throw new UnreadableAddress("malformed server in a SQL Server address");
      }
    }
    String host = text.substring(0, hostEnd);
    String rest = text.substring(hostEnd);
    String instance = null;
    if (rest.startsWith("\\")) {
      int instanceEnd = firstOf(rest, ":\\", 1);
      instance = rest.substring(1, instanceEnd);
      if (instance.isEmpty()) {
        throw new UnreadableAddress("malformed server in a SQL Server address");
      }
      rest = rest.substring(instanceEnd);
    }
    String port = null;
    if (rest.startsWith(":")) {
      port = rest.substring(1);
      if (!isDigits(port)) {
        throw new UnreadableAddress("malformed server in a SQL Server address");
      }
      rest = "";
    }
    if (!rest.isEmpty()) {
      throw new UnreadableAddress("malformed server in a SQL Server address");
    }
    return new String[] {host, instance, port};
  }

  // --- oracle-thin ------------------------------------------------------------------------------

  /** The {@code [ "//" ] host [ ":" port ]} an Oracle thin reading starts with. */
  private record OracleServer(String host, @Nullable String port, int end) {}

  /**
   * The {@code [ "//" ] host [ ":" port ]} at {@code start}; null when none starts there, or when
   * its host runs into another {@code @}, which is another reading's.
   */
  @Nullable
  private static OracleServer oracleServer(String body, int start) {
    int i = body.startsWith("//", start) ? start + 2 : start;
    int hostEnd = firstOf(body, ORACLE_HOST_END, i);
    if (hostEnd == i || body.startsWith("(", i)) {
      return null;
    }
    if (hostEnd < body.length() && body.charAt(hostEnd) == '@') {
      return null;
    }
    int end = hostEnd;
    String port = null;
    if (end < body.length() && body.charAt(end) == ':') {
      int k = end + 1;
      while (k < body.length() && isDigit(body.charAt(k))) {
        k++;
      }
      if (k > end + 1) {
        port = body.substring(end + 1, k);
        end = k;
      }
    }
    return new OracleServer(body.substring(i, hostEnd), port, end);
  }

  /**
   * The host and port of an {@code oracle-thin} body; empty when there is none: a TNS descriptor
   * can list several addresses, and without an {@code @} the body may be just {@code
   * user/password}. As for any address, every {@code @} before the driver's is another place the
   * user info could end, and must name the same host.
   */
  static String oracleThinAuthority(String body) {
    Reading reading = driverReading(body);
    if (!reading.hasUserInfo()) {
      return "";
    }
    OracleServer server = oracleServer(body, reading.userInfoEnd());
    if (server == null) {
      return "";
    }
    // A non-empty user info is followed by the host; an @ alone is no user info.
    if (tailNamesAnotherServer(body.substring(server.end()), reading.userInfoEnd() > 1)) {
      return "";
    }
    List<Integer> ends = userInfoEnds(body, QUERY_START);
    for (int start : ends.subList(1, ends.size() - 1)) {
      OracleServer other = oracleServer(body, start);
      if (other != null && !asciiLower(other.host()).equals(asciiLower(server.host()))) {
        return "";
      }
    }
    return server.port() != null ? server.host() + ":" + server.port() : server.host();
  }

  // --- address ----------------------------------------------------------------------------------

  static String stripJdbc(String text) {
    return startsWithIgnoreCase(text, JDBC_PREFIX) ? text.substring(JDBC_PREFIX.length()) : text;
  }

  /** The server a {@code uri}, {@code sql-server} or {@code bare} address names. */
  static String schemeAuthority(@Nullable String scheme, String rest) throws UnreadableAddress {
    if (SQL_SERVER_SCHEME.equals(scheme) || JTDS_SCHEME.equals(scheme)) {
      return sqlServerAuthority(JTDS_SCHEME.equals(scheme), rest);
    }
    return uriAuthority(scheme, rest);
  }

  // --- characters -------------------------------------------------------------------------------

  static String stripSpace(String value) {
    int start = 0;
    int end = value.length();
    while (start < end && SPACE.indexOf(value.charAt(start)) >= 0) {
      start++;
    }
    while (end > start && SPACE.indexOf(value.charAt(end - 1)) >= 0) {
      end--;
    }
    return value.substring(start, end);
  }

  static boolean startsWithIgnoreCase(String text, String prefix) {
    return asciiLower(text).startsWith(prefix);
  }

  static boolean isDigits(String value) {
    return !value.isEmpty() && value.chars().allMatch(c -> c >= '0' && c <= '9');
  }

  private static int skipSpace(String text, int i) {
    while (i < text.length() && SPACE.indexOf(text.charAt(i)) >= 0) {
      i++;
    }
    return i;
  }

  private static boolean hasAnyOrNotHost(String text, String chars) {
    for (int i = 0; i < text.length(); i++) {
      char c = text.charAt(i);
      if (chars.indexOf(c) >= 0 || isNotHost(c)) {
        return true;
      }
    }
    return false;
  }

  private static boolean isDigit(char c) {
    return c >= '0' && c <= '9';
  }

  private static boolean isAlpha(char c) {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
  }

  private static boolean isPropertyNameChar(char c) {
    return isAlpha(c) || isDigit(c) || c == '_' || c == '.';
  }
}
