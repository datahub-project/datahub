package com.datahub.graphql;

import com.linkedin.datahub.graphql.exception.DataHubGraphQLError;
import graphql.GraphQLError;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;

/**
 * Masks credentials in GraphQL requests before they are logged. Mutations such as upsertConnection
 * (blob), createSecret / updateSecret (value) and acceptRole (inviteToken) take credentials as
 * plain variables, and the debug and error logs print the query and its variables.
 *
 * <p>Matching is by variable and field name, which misses a credential passed under a client-chosen
 * variable name or written inline in the query text. So for operations whose whole purpose is to
 * carry a credential (createSecret, updateSecret, acceptRole) the query text and error messages are
 * not logged and standalone variables are masked.
 */
final class GraphQLVariableRedactor {

  static final String REDACTED = "***REDACTED***";

  // blob: upsertConnection sends the whole connection (bot tokens, OAuth tokens, API keys) as one
  // JSON string. serviceaccountkey: a whole service account JSON key.
  private static final Pattern SENSITIVE_KEY =
      Pattern.compile(
          "password|passwd|secret|token|apikey|privatekey|serviceaccountkey|credential|accesskey"
              + "|blob");

  // Keys that name, point at or configure a credential rather than hold it (e.g. clientSecretUrn,
  // tokenUrl, privateKeyId, authHeaderName, credentialMode, tokenAuthMethod). Keeping them makes
  // failed requests debuggable.
  private static final Pattern REFERENCE_KEY =
      Pattern.compile(
          ".*(urn|url|id|ids|name|headername|queryparam|scheme|audience|durations|mode|method"
              + "|location)$");

  // Entry names whose value is a credential, for {key, value} entries such as custom headers and
  // token parameters (e.g. a static client_assertion).
  private static final Pattern AUTH_HEADER_NAME =
      Pattern.compile("auth|cookie|session|signature|assertion");

  // createSecret / updateSecret carry the secret in a field named "value", too generic to mask for
  // every operation. Match on the query text so this works when the document was not parsed.
  private static final Pattern SECRET_VALUE_OPERATION =
      Pattern.compile("\\b(createSecret|updateSecret)\\b");

  // Operations that take a credential (a secret value, an invite token). Their query text is never
  // logged.
  private static final Pattern CREDENTIAL_OPERATION =
      Pattern.compile("\\b(createSecret|updateSecret|acceptRole)\\b");

  static final String QUERY_NOT_LOGGED = "<query not logged: it carries a credential>";
  static final String RESPONSE_NOT_LOGGED =
      "<response not logged: the operation carries a credential>";

  private static final String VALUE_KEY = "value";
  private static final List<String> HEADER_NAME_KEYS = List.of("key", "name");

  private GraphQLVariableRedactor() {}

  /** The query text to log, or a placeholder for an operation that carries a credential. */
  @Nonnull
  static String queryForLog(@Nullable final String query, final int maxWidth) {
    if (carriesCredential(query)) {
      return QUERY_NOT_LOGGED;
    }
    return StringUtils.abbreviate(String.valueOf(query), maxWidth);
  }

  /**
   * The response body to log, or a placeholder for an operation that carries a credential: its
   * errors can quote the submitted key.
   */
  @Nonnull
  static String responseForLog(@Nullable final String query, @Nonnull final String responseBody) {
    return carriesCredential(query) ? RESPONSE_NOT_LOGGED : responseBody;
  }

  /**
   * The errors to log: each error's message, type, path and location. For an operation that carries
   * a credential the message is left out: graphql-java puts the offending input, inline key
   * included, in some validation messages.
   */
  @Nonnull
  static String errorsForLog(
      @Nullable final String query, @Nonnull final List<GraphQLError> errors) {
    final boolean withMessage = !carriesCredential(query);
    final List<String> logged = new ArrayList<>(errors.size());
    for (final GraphQLError error : errors) {
      logged.add(describe(error, withMessage));
    }
    if (withMessage) {
      return logged.toString();
    }
    return logged + " (messages not logged: the operation carries a credential)";
  }

  /**
   * Formats one error without its toString(): DataHubGraphQLError's toString() leaves out the
   * message, so the log would not say why the request failed.
   */
  private static String describe(final GraphQLError error, final boolean withMessage) {
    final StringBuilder sb = new StringBuilder("{");
    if (withMessage) {
      sb.append("message=").append(error.getMessage()).append(", ");
    }
    return sb.append("type=")
        .append(errorType(error))
        .append(", path=")
        .append(error.getPath())
        .append(", locations=")
        .append(error.getLocations())
        .append('}')
        .toString();
  }

  /**
   * A DataHubGraphQLError's type is always DataFetchingException; its code (e.g. UNAUTHORIZED) is
   * in the "type" extension.
   */
  private static Object errorType(final GraphQLError error) {
    if (error instanceof DataHubGraphQLError && error.getExtensions() != null) {
      final Object code = error.getExtensions().get("type");
      if (code != null) {
        return code;
      }
    }
    return error.getErrorType();
  }

  @Nonnull
  static String toLogString(
      @Nullable final String query,
      @Nonnull final Map<String, Object> variables,
      final int maxWidth) {
    return StringUtils.abbreviate(String.valueOf(redact(query, variables)), maxWidth);
  }

  @Nonnull
  static Map<String, Object> redact(
      @Nullable final String query, @Nonnull final Map<String, Object> variables) {
    final boolean maskSecretValue = query != null && SECRET_VALUE_OPERATION.matcher(query).find();
    final Map<String, Object> result = redactMap(variables, maskSecretValue);
    if (carriesCredential(query)) {
      // An input object's keys are schema field names, which the rules above recognise. A
      // standalone variable's name is the client's choice, so mask its text.
      variables.forEach(
          (name, value) -> {
            if (!(value instanceof Map<?, ?>)) {
              result.put(name, maskSensitive(value, maskSecretValue));
            }
          });
    }
    return result;
  }

  private static Map<String, Object> redactMap(final Map<?, ?> map, final boolean maskSecretValue) {
    final boolean maskValue = maskSecretValue || isAuthHeaderEntry(map);
    final Map<String, Object> result = new LinkedHashMap<>(map.size());
    for (Map.Entry<?, ?> entry : map.entrySet()) {
      final String key = String.valueOf(entry.getKey());
      final Object value = entry.getValue();
      final String normalized = normalize(key);
      if ((maskValue && VALUE_KEY.equals(normalized)) || isSensitiveKey(normalized)) {
        result.put(key, maskSensitive(value, maskSecretValue));
      } else {
        result.put(key, redactValue(value, maskSecretValue));
      }
    }
    return result;
  }

  /**
   * Masks text under a credential-named key. Booleans, numbers and enums stay readable (e.g.
   * extractJwtAccessTokenClaims), and objects are walked so their reference fields stay readable
   * (e.g. the credentialUrn and header settings in sharedApiKeyConfig).
   */
  private static Object maskSensitive(final Object value, final boolean maskSecretValue) {
    if (value instanceof CharSequence) {
      return REDACTED;
    }
    if (value instanceof Map<?, ?> map) {
      return redactMap(map, maskSecretValue);
    }
    if (value instanceof List<?> list) {
      final List<Object> result = new ArrayList<>(list.size());
      for (Object item : list) {
        result.add(maskSensitive(item, maskSecretValue));
      }
      return result;
    }
    return value;
  }

  private static Object redactValue(final Object value, final boolean maskSecretValue) {
    if (value instanceof Map<?, ?> map) {
      return redactMap(map, maskSecretValue);
    }
    if (value instanceof List<?> list) {
      final List<Object> result = new ArrayList<>(list.size());
      for (Object item : list) {
        result.add(redactValue(item, maskSecretValue));
      }
      return result;
    }
    return value;
  }

  private static boolean isAuthHeaderEntry(final Map<?, ?> map) {
    if (!map.containsKey(VALUE_KEY)) {
      return false;
    }
    for (String nameKey : HEADER_NAME_KEYS) {
      if (map.get(nameKey) instanceof CharSequence headerName) {
        final String normalized = normalize(headerName.toString());
        if (SENSITIVE_KEY.matcher(normalized).find()
            || AUTH_HEADER_NAME.matcher(normalized).find()) {
          return true;
        }
      }
    }
    return false;
  }

  private static boolean carriesCredential(@Nullable final String query) {
    return query != null && CREDENTIAL_OPERATION.matcher(query).find();
  }

  private static boolean isSensitiveKey(final String normalized) {
    return SENSITIVE_KEY.matcher(normalized).find() && !REFERENCE_KEY.matcher(normalized).matches();
  }

  private static String normalize(final String key) {
    return key.toLowerCase(Locale.ROOT).replace("_", "").replace("-", "");
  }
}
