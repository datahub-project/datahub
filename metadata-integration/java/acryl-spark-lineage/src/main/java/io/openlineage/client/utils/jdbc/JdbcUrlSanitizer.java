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
  // whole or cut at the "?". When a URL can carry credentials, upstream's output is now kept only
  // as far as a plain host[:port] authority, and only when nothing suggests the authority was cut
  // inside the credentials; otherwise the namespace keeps the scheme alone. Only URLs no extractor
  // could parse reach this class, so losing their host costs no lineage: dataset names do not use
  // it. URLs without credentials keep upstream's output unchanged.
  private static final Pattern SCHEME = Pattern.compile("^([A-Za-z][A-Za-z0-9+.-]*):");
  private static final Pattern AUTHORITY_END = Pattern.compile("[/?#;]");
  private static final String HOST = "(?:[A-Za-z0-9._-]+|\\[[0-9A-Fa-f:.]+]|[0-9A-Fa-f:.]+)";
  private static final Pattern PLAIN_AUTHORITY =
      Pattern.compile("(?:" + HOST + "(?::[0-9]{1,5})?(?:," + HOST + "(?::[0-9]{1,5})?)*)?");
  // oracle:thin:@host... - an "@" right after the driver prefix separates no credentials.
  private static final Pattern PLAIN_PREFIX = Pattern.compile("[A-Za-z0-9]+(?::[A-Za-z0-9]+)*:");
  private static final Pattern PLAIN_PREFIX_AT =
      Pattern.compile("^[A-Za-z0-9]+(?::[A-Za-z0-9]+)*:@");
  private static final Pattern PASSWORD_KEY = Pattern.compile("(?i)password\\s*=");
  private static final Pattern UPSTREAM_PASSWORD_PARAM =
      Pattern.compile("(?i)[,;&:]?password=[^,;&:()]+[,;&:]?");
  // What may follow a password upstream removed whole: the end, or the next key= (upstream already
  // consumed the delimiter before it). Anything else is the rest of a password that held one of
  // upstream's delimiters.
  private static final String KEY = "\\s*[A-Za-z][\\w.-]*\\s*=";
  private static final Pattern CLEAN_PARAM_END = Pattern.compile("$|" + KEY);
  // Inside a parameter group, as in MySQL's (host=h,port=p,password=x),(host=...): the ")" that
  // closes the group, then the end or the next group or key=.
  private static final Pattern CLEAN_GROUP_END =
      Pattern.compile("\\)(?:$|,?\\s*\\(" + KEY + "|," + KEY + ")");
  // Password keys upstream does not remove at all.
  private static final Pattern OTHER_PASSWORD_KEY =
      Pattern.compile("(?i)(?:^|[?&;,(/#:])\\s*(?:pwd|passwd)\\s*=");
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
    if (passwordLeftBehind(jdbcUrl)) {
      // The rest of the password can sit anywhere after the parameter, even where it reads as a
      // second host, so nothing past the scheme is kept.
      return schemeOnly(jdbcUrl);
    }
    return hasUserinfo(jdbcUrl) ? withoutCredentials(jdbcUrl, sanitized) : sanitized;
  }

  // Whether some password parameter is not removed whole by upstream's PARAMS regex.
  private static boolean passwordLeftBehind(String jdbcUrl) {
    if (OTHER_PASSWORD_KEY.matcher(jdbcUrl).find()) {
      return true;
    }
    int passwordKeys = 0;
    for (Matcher key = PASSWORD_KEY.matcher(jdbcUrl); key.find(); ) {
      passwordKeys++;
    }
    int removedWhole = 0;
    for (Matcher param = UPSTREAM_PASSWORD_PARAM.matcher(jdbcUrl); param.find(); ) {
      if (!endsCleanly(jdbcUrl, param.start(), param.end())) {
        return true;
      }
      removedWhole++;
    }
    return removedWhole != passwordKeys;
  }

  private static boolean endsCleanly(String jdbcUrl, int start, int end) {
    if (CLEAN_PARAM_END.matcher(jdbcUrl).region(end, jdbcUrl.length()).lookingAt()) {
      return true;
    }
    return insideGroup(jdbcUrl, start)
        && CLEAN_GROUP_END.matcher(jdbcUrl).region(end, jdbcUrl.length()).lookingAt();
  }

  // Whether a "(" before the parameter is still open.
  private static boolean insideGroup(String jdbcUrl, int paramStart) {
    int depth = 0;
    for (int i = 0; i < paramStart; i++) {
      char c = jdbcUrl.charAt(i);
      if (c == '(') {
        depth++;
      } else if (c == ')' && depth > 0) {
        depth--;
      }
    }
    return depth > 0;
  }

  private static boolean hasUserinfo(String jdbcUrl) {
    String rest = IDENTITY_PARAMS.matcher(jdbcUrl).replaceAll("");
    return PLAIN_PREFIX_AT.matcher(rest).replaceFirst("").indexOf('@') >= 0;
  }

  private static String withoutCredentials(String jdbcUrl, String sanitized) {
    String original = IDENTITY_AND_PASSWORD_PARAMS.matcher(jdbcUrl).replaceAll("");
    int separator = original.indexOf("://");
    int sanitizedSeparator = sanitized.indexOf("://");
    if (separator >= 0) {
      // scheme://[userinfo@]authority[/;?#...]: an "@" before the authority ends is the userinfo
      // separator. One after it means the authority was cut inside the credentials.
      String rest = original.substring(separator + 3);
      if (rest.indexOf('@', authorityEnd(rest)) >= 0 || sanitizedSeparator < 0) {
        return schemeOnly(jdbcUrl);
      }
      return plainAuthority(sanitized, sanitizedSeparator + 3, jdbcUrl);
    }
    // Opaque forms such as oracle:thin:user/password@host:port/service. Upstream must have reduced
    // the credentials to the driver prefix, leaving a single "@".
    int at = sanitized.indexOf('@');
    if (at < 0
        || sanitized.indexOf('@', at + 1) >= 0
        || original.indexOf('@') < 0
        || !PLAIN_PREFIX.matcher(sanitized.substring(0, at)).matches()) {
      return schemeOnly(jdbcUrl);
    }
    return plainAuthority(sanitized, at + 1, jdbcUrl);
  }

  // The sanitized namespace up to the end of its authority, when that authority is host[:port].
  private static String plainAuthority(String sanitized, int authorityStart, String jdbcUrl) {
    String rest = sanitized.substring(authorityStart);
    String authority = rest.substring(0, authorityEnd(rest));
    return PLAIN_AUTHORITY.matcher(authority).matches()
        ? sanitized.substring(0, authorityStart) + authority
        : schemeOnly(jdbcUrl);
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
