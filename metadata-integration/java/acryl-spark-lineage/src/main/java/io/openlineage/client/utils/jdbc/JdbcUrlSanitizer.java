/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.utils.jdbc;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

class JdbcUrlSanitizer {
  private static final String SLASH_DELIMITER_USER_PASSWORD_REGEX =
      "[A-Za-z0-9_%]+//?[A-Za-z0-9_%]*@";
  private static final String COLON_DELIMITER_USER_PASSWORD_REGEX =
      "([/|,])[A-Za-z0-9_%]+:?[A-Za-z0-9_%]*@";
  private static final String PARAMS_USER_PASSWORD_REGEX =
      "(?i)[,;&:]?(?:user|username|password)=[^,;&:()]+[,;&:]?";
  private static final String DUPLICATED_DELIMITERS = "(\\(\\)){2,}|[,;&:]{2,}";
  private static final String QUERY_PARAMS_REGEX = "\\?.*$";

  // DataHub: the regexes above only recognise credentials made of [A-Za-z0-9_%]. A password with
  // any other character (e.g. "pa?ss", "1234#x", "pa;ss") survived into the dataset namespace,
  // whole or cut at the "?". When a URL can carry credentials, the namespace is now built from the
  // original URL instead: its plain host[:port], or the scheme alone when the host cannot be
  // trusted. Nothing after the host is kept, so no part of a password can follow it. Only URLs no
  // extractor could parse reach this class, and dataset names do not use the host, so this costs
  // no lineage. URLs without credentials keep upstream's output unchanged.
  private static final Pattern SCHEME = Pattern.compile("^([A-Za-z][A-Za-z0-9+.-]*):");
  private static final Pattern AUTHORITY_END = Pattern.compile("[/?#;]");
  private static final Pattern TRAILING_DELIMITERS = Pattern.compile("[:,]+$");
  // A host name or IPv4 address, or a bracketed IPv6 address. Unbracketed IPv6 is not accepted:
  // its hex-and-colon shape also fits what removing a parameter can leave, e.g. "abc:,beef:1".
  private static final String HOST = "(?:[A-Za-z0-9._-]+|\\[[0-9A-Fa-f:.]+])";
  private static final Pattern PLAIN_AUTHORITY =
      Pattern.compile(HOST + "(?::[0-9]{1,5})?(?:," + HOST + "(?::[0-9]{1,5})?)*");
  // oracle:thin:@host... - an "@" right after the driver prefix separates no credentials.
  private static final Pattern PLAIN_PREFIX_AT =
      Pattern.compile("^[A-Za-z0-9]+(?::[A-Za-z0-9]+)*:@");
  private static final Pattern PASSWORD_KEY = Pattern.compile("(?i)(?:password|pwd|passwd)\\s*=");
  // Parameters whose value may hold an "@" that is not a userinfo separator: an e-mail login or a
  // Kerberos principal.
  private static final String IDENTITY_KEYS =
      "user|username|uid|userid|principal|krbprincipal|kerberosprincipal";
  private static final Pattern IDENTITY_PARAMS =
      Pattern.compile("(?i)(?:^|(?<=[?&;,(/#:]))\\s*(?:" + IDENTITY_KEYS + ")\\s*=[^?&;,(#]*");
  private static final Pattern IDENTITY_AND_PASSWORD_PARAMS =
      Pattern.compile(
          "(?i)(?:^|(?<=[?&;,(/#:]))\\s*(?:"
              + IDENTITY_KEYS
              + "|password|pwd|passwd)\\s*=[^?&;,(#]*");

  /**
   * JdbcUrl can contain username and password this method clean-up credentials from jdbcUrl. Also
   * drop query params as they include a lot of useless options, like timeout
   *
   * @param jdbcUrl url to database
   * @return String
   */
  public static String dropSensitiveData(String jdbcUrl) {
    String sanitized =
        jdbcUrl
            .replaceAll(SLASH_DELIMITER_USER_PASSWORD_REGEX, "@")
            .replaceAll(COLON_DELIMITER_USER_PASSWORD_REGEX, "$1")
            .replaceAll(PARAMS_USER_PASSWORD_REGEX, "")
            .replaceAll(DUPLICATED_DELIMITERS, "")
            .replaceAll(QUERY_PARAMS_REGEX, "");
    return mayCarryCredentials(jdbcUrl) ? hostOnly(jdbcUrl) : sanitized;
  }

  private static boolean mayCarryCredentials(String jdbcUrl) {
    if (PASSWORD_KEY.matcher(jdbcUrl).find()) {
      return true;
    }
    String rest = IDENTITY_PARAMS.matcher(jdbcUrl).replaceAll("");
    return PLAIN_PREFIX_AT.matcher(rest).replaceFirst("").indexOf('@') >= 0;
  }

  // The namespace from the original URL's host[:port] alone, or the scheme alone.
  private static String hostOnly(String jdbcUrl) {
    String original = IDENTITY_AND_PASSWORD_PARAMS.matcher(jdbcUrl).replaceAll("");
    String scheme = schemeOnly(jdbcUrl);
    int separator = original.indexOf("://");
    if (separator >= 0) {
      if (passwordInAuthority(jdbcUrl)) {
        // What removing it left behind would sit among the hosts.
        return scheme;
      }
      // scheme://[userinfo@]authority[/;?#...]: an "@" before the authority ends separates the
      // userinfo. One after it means the authority was cut inside the credentials.
      String rest = original.substring(separator + 3);
      int end = authorityEnd(rest);
      if (rest.indexOf('@', end) >= 0) {
        return scheme;
      }
      String authority = hostsWithoutUserinfo(rest.substring(0, end));
      return authority != null && PLAIN_AUTHORITY.matcher(authority).matches()
          ? scheme + authority
          : scheme;
    }
    // Opaque forms such as oracle:thin:user/password@host:port/service: the credentials end at
    // the last "@". Which of the ":"-separated tokens before them belong to the driver cannot be
    // told from a user name, so the namespace takes the scheme://host form instead.
    int at = original.lastIndexOf('@');
    if (at < 0) {
      return scheme;
    }
    String rest = original.substring(at + 1);
    String authority = rest.substring(0, authorityEnd(rest));
    return PLAIN_AUTHORITY.matcher(authority).matches() ? scheme + authority : scheme;
  }

  // Whether a password parameter starts before the authority of a scheme://authority URL ends.
  private static boolean passwordInAuthority(String jdbcUrl) {
    int start = jdbcUrl.indexOf("://") + 3;
    int end = start + authorityEnd(jdbcUrl.substring(start));
    Matcher key = PASSWORD_KEY.matcher(jdbcUrl).region(start, jdbcUrl.length());
    return key.find() && key.start() < end;
  }

  // host1[:port],host2[:port] with any userinfo removed, e.g. user:pw@h1:5432,h2:5432 or
  // user:pw@h1:5432,user:pw@h2:5432. Only the first host carries userinfo, or every host carries
  // the same. A "," inside a password always puts the "@" that ends it in a later part, with
  // other userinfo than the first part's, so the split fell inside the password and null is
  // returned. The trailing ":" or "," a removed parameter leaves (hostname:user=x;...) is dropped.
  private static String hostsWithoutUserinfo(String authority) {
    String[] parts = TRAILING_DELIMITERS.matcher(authority).replaceAll("").split(",", -1);
    String first = userinfo(parts[0]);
    boolean firstOnly = !first.isEmpty();
    boolean allSame = true;
    StringBuilder hosts = new StringBuilder();
    for (int i = 0; i < parts.length; i++) {
      String partUserinfo = userinfo(parts[i]);
      if (i > 0) {
        firstOnly &= partUserinfo.isEmpty();
        allSame &= partUserinfo.equals(first);
      }
      hosts.append(i == 0 ? "" : ",").append(parts[i].substring(parts[i].lastIndexOf('@') + 1));
    }
    return firstOnly || allSame ? hosts.toString() : null;
  }

  private static String userinfo(String part) {
    int at = part.lastIndexOf('@');
    return at < 0 ? "" : part.substring(0, at);
  }

  private static int authorityEnd(String rest) {
    Matcher end = AUTHORITY_END.matcher(rest);
    return end.find() ? end.start() : rest.length();
  }

  private static String schemeOnly(String jdbcUrl) {
    Matcher scheme = SCHEME.matcher(jdbcUrl);
    return scheme.find() ? scheme.group(1) + "://" : "";
  }
}
