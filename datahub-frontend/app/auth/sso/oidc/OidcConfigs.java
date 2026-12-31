package auth.sso.oidc;

import static auth.AuthUtils.*;
import static auth.ConfigUtil.*;

import auth.sso.SsoConfigs;
import com.datahub.authentication.oidc.OidcClientAuthentication;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.EqualsAndHashCode;
import lombok.Getter;

/** Class responsible for extracting and validating OIDC related configurations. */
@Getter
@EqualsAndHashCode(callSuper = true)
public class OidcConfigs extends SsoConfigs {

  /** Required configs */
  public static final String OIDC_CLIENT_ID_CONFIG_PATH = "auth.oidc.clientId";

  public static final String OIDC_CLIENT_SECRET_CONFIG_PATH = "auth.oidc.clientSecret";
  public static final String OIDC_DISCOVERY_URI_CONFIG_PATH = "auth.oidc.discoveryUri";

  /** Optional configs */
  public static final String OIDC_USERNAME_CLAIM_CONFIG_PATH = "auth.oidc.userNameClaim";

  public static final String OIDC_USERNAME_CLAIM_REGEX_CONFIG_PATH = "auth.oidc.userNameClaimRegex";
  public static final String OIDC_SCOPE_CONFIG_PATH = "auth.oidc.scope";
  public static final String OIDC_CLIENT_NAME_CONFIG_PATH = "auth.oidc.clientName";
  public static final String OIDC_CLIENT_AUTHENTICATION_METHOD_CONFIG_PATH =
      "auth.oidc.clientAuthenticationMethod";
  public static final String OIDC_JIT_PROVISIONING_ENABLED_CONFIG_PATH =
      "auth.oidc.jitProvisioningEnabled";
  public static final String OIDC_PRE_PROVISIONING_REQUIRED_CONFIG_PATH =
      "auth.oidc.preProvisioningRequired";
  public static final String OIDC_EXTRACT_GROUPS_ENABLED = "auth.oidc.extractGroupsEnabled";
  public static final String OIDC_GROUPS_CLAIM_CONFIG_PATH_CONFIG_PATH =
      "auth.oidc.groupsClaim"; // Claim expected to be an array of group names.
  public static final String OIDC_RESPONSE_TYPE = "auth.oidc.responseType";
  public static final String OIDC_RESPONSE_MODE = "auth.oidc.responseMode";
  public static final String OIDC_USE_NONCE = "auth.oidc.useNonce";
  public static final String OIDC_CUSTOM_PARAM_RESOURCE = "auth.oidc.customParam.resource";
  public static final String OIDC_READ_TIMEOUT = "auth.oidc.readTimeout";
  public static final String OIDC_CONNECT_TIMEOUT = "auth.oidc.connectTimeout";
  public static final String OIDC_EXTRACT_JWT_ACCESS_TOKEN_CLAIMS =
      "auth.oidc.extractJwtAccessTokenClaims";
  public static final String OIDC_PREFERRED_JWS_ALGORITHM = "auth.oidc.preferredJwsAlgorithm";
  public static final String OIDC_GRANT_TYPE = "auth.oidc.grantType";
  public static final String OIDC_ACR_VALUES = "auth.oidc.acrValues";
  public static final String OIDC_HTTP_RETRY_ATTEMPTS = "auth.oidc.httpRetryAttempts";
  public static final String OIDC_HTTP_RETRY_DELAY = "auth.oidc.httpRetryDelay";
  public static final String OIDC_ACCESS_DENIED_REDIRECT_URL = "auth.oidc.accessDeniedRedirectUrl";
  public static final String OIDC_ACCESS_DENIED_MESSAGE = "auth.oidc.accessDeniedMessage";
  public static final String OIDC_DISABLE_PKCE = "auth.oidc.disablePkce";
  public static final String OIDC_REQUIRED_GROUPS_CONFIG_PATH = "auth.oidc.requiredGroups";

  public static final String OIDC_PRIVATE_KEY_CONFIG_PATH = "auth.oidc.privateKey";
  public static final String OIDC_PRIVATE_KEY_PATH_CONFIG_PATH = "auth.oidc.privateKeyPath";
  public static final String OIDC_PRIVATE_KEY_ID_CONFIG_PATH = "auth.oidc.privateKeyId";
  public static final String OIDC_PRIVATE_KEY_JWS_ALGORITHM_CONFIG_PATH =
      "auth.oidc.privateKeyJwsAlgorithm";
  public static final String OIDC_PRIVATE_KEY_JWT_AUDIENCE_CONFIG_PATH =
      "auth.oidc.privateKeyJwtAudience";
  public static final String OIDC_CERTIFICATE_PATH_CONFIG_PATH = "auth.oidc.certificatePath";

  /** Default values */
  private static final String DEFAULT_OIDC_USERNAME_CLAIM = "email";

  private static final String DEFAULT_OIDC_USERNAME_CLAIM_REGEX = "(.*)";
  private static final String DEFAULT_OIDC_SCOPE = "openid profile email";
  // Often "group" must be included for groups.
  private static final String DEFAULT_OIDC_CLIENT_NAME = "oidc";
  private static final String DEFAULT_OIDC_CLIENT_AUTHENTICATION_METHOD = "client_secret_basic";
  private static final String DEFAULT_OIDC_JIT_PROVISIONING_ENABLED = "true";
  private static final String DEFAULT_OIDC_PRE_PROVISIONING_REQUIRED = "false";
  private static final String DEFAULT_OIDC_EXTRACT_GROUPS_ENABLED = "false";
  // False since extraction of groups can overwrite existing group membership.
  private static final String DEFAULT_OIDC_GROUPS_CLAIM = "groups";
  private static final String DEFAULT_OIDC_READ_TIMEOUT = "5000";
  private static final String DEFAULT_OIDC_CONNECT_TIMEOUT = "1000";
  private static final String DEFAULT_OIDC_HTTP_RETRY_ATTEMPTS = "3";
  private static final String DEFAULT_OIDC_HTTP_RETRY_DELAY = "1000";

  private final String clientId;
  private final String clientSecret;
  private final String discoveryUri;
  private final String userNameClaim;
  private final String userNameClaimRegex;
  private final String scope;
  private final String clientName;
  private final String clientAuthenticationMethod;
  private final boolean jitProvisioningEnabled;
  private final boolean preProvisioningRequired;
  private final boolean extractGroupsEnabled;
  private final String groupsClaimName;
  private final Optional<String> responseType;
  private final Optional<String> responseMode;
  private final Optional<Boolean> useNonce;
  private final Optional<String> customParamResource;
  private final String readTimeout;
  private final String connectTimeout;
  private final Optional<Boolean> extractJwtAccessTokenClaims;
  private final Optional<String> preferredJwsAlgorithm;
  private final Optional<String> grantType;
  private final Optional<String> acrValues;
  private final String httpRetryAttempts;
  private final String httpRetryDelay;
  private final Optional<String> accessDeniedRedirectUrl;
  private final Optional<String> accessDeniedMessage;
  private final boolean disablePkce;
  private final Optional<String> privateKey;
  private final Optional<String> privateKeyPath;
  private final Optional<String> privateKeyId;
  private final Optional<String> privateKeyJwsAlgorithm;
  private final Optional<String> privateKeyJwtAudience;
  private final Optional<String> certificate;
  private final Optional<String> certificatePath;

  /* Group Access Control */
  private final Set<String> requiredGroups;

  public OidcConfigs(Builder builder) {
    super(builder);
    this.clientId = builder.clientId;
    this.clientSecret = builder.clientSecret;
    this.discoveryUri = builder.discoveryUri;
    this.userNameClaim = builder.userNameClaim;
    this.userNameClaimRegex = builder.userNameClaimRegex;
    this.scope = builder.scope;
    this.clientName = builder.clientName;
    this.clientAuthenticationMethod = builder.clientAuthenticationMethod;
    this.jitProvisioningEnabled = builder.jitProvisioningEnabled;
    this.preProvisioningRequired = builder.preProvisioningRequired;
    this.extractGroupsEnabled = builder.extractGroupsEnabled;
    this.groupsClaimName = builder.groupsClaimName;
    this.responseType = builder.responseType;
    this.responseMode = builder.responseMode;
    this.useNonce = builder.useNonce;
    this.customParamResource = builder.customParamResource;
    this.readTimeout = builder.readTimeout;
    this.connectTimeout = builder.connectTimeout;
    this.extractJwtAccessTokenClaims = builder.extractJwtAccessTokenClaims;
    this.preferredJwsAlgorithm = builder.preferredJwsAlgorithm;
    this.acrValues = builder.acrValues;
    this.grantType = builder.grantType;
    this.httpRetryAttempts = builder.httpRetryAttempts;
    this.httpRetryDelay = builder.httpRetryDelay;
    this.accessDeniedRedirectUrl = builder.accessDeniedRedirectUrl;
    this.accessDeniedMessage = builder.accessDeniedMessage;
    this.disablePkce = builder.disablePkce;
    this.privateKey = builder.privateKey;
    this.privateKeyPath = builder.privateKeyPath;
    this.privateKeyId = builder.privateKeyId;
    this.privateKeyJwsAlgorithm = builder.privateKeyJwsAlgorithm;
    this.privateKeyJwtAudience = builder.privateKeyJwtAudience;
    this.certificate = builder.certificate;
    this.certificatePath = builder.certificatePath;
    this.requiredGroups = builder.requiredGroups;
  }

  public String getHttpRetryAttempts() {
    return httpRetryAttempts;
  }

  public String getHttpRetryDelay() {
    return httpRetryDelay;
  }

  /**
   * True when the private_key_jwt assertion's aud is the IdP issuer (Auth0), not its token
   * endpoint.
   */
  public boolean privateKeyJwtAudienceIsIssuer() {
    return OidcClientAuthentication.audienceIsIssuer(privateKeyJwtAudience.orElse(null));
  }

  public boolean usesPrivateKeyJwt() {
    return OidcClientAuthentication.usesPrivateKeyJwt(clientAuthenticationMethod);
  }

  public static class Builder extends SsoConfigs.Builder<Builder> {
    private String clientId;
    private String clientSecret;
    private String discoveryUri;
    private String userNameClaim = DEFAULT_OIDC_USERNAME_CLAIM;
    private String userNameClaimRegex = DEFAULT_OIDC_USERNAME_CLAIM_REGEX;
    private String scope = DEFAULT_OIDC_SCOPE;
    private String clientName = DEFAULT_OIDC_CLIENT_NAME;
    private String clientAuthenticationMethod = DEFAULT_OIDC_CLIENT_AUTHENTICATION_METHOD;
    private boolean jitProvisioningEnabled =
        Boolean.parseBoolean(DEFAULT_OIDC_JIT_PROVISIONING_ENABLED);
    private boolean preProvisioningRequired =
        Boolean.parseBoolean(DEFAULT_OIDC_PRE_PROVISIONING_REQUIRED);
    private boolean extractGroupsEnabled =
        Boolean.parseBoolean(DEFAULT_OIDC_EXTRACT_GROUPS_ENABLED);
    private String groupsClaimName = DEFAULT_OIDC_GROUPS_CLAIM;
    private Optional<String> responseType = Optional.empty();
    private Optional<String> responseMode = Optional.empty();
    private Optional<Boolean> useNonce = Optional.empty();
    private Optional<String> customParamResource = Optional.empty();
    private String readTimeout = DEFAULT_OIDC_READ_TIMEOUT;
    private String connectTimeout = DEFAULT_OIDC_CONNECT_TIMEOUT;
    private Optional<Boolean> extractJwtAccessTokenClaims = Optional.empty();
    private Optional<String> preferredJwsAlgorithm = Optional.empty();
    private Optional<String> grantType = Optional.empty();
    private Optional<String> acrValues = Optional.empty();
    private String httpRetryAttempts = DEFAULT_OIDC_HTTP_RETRY_ATTEMPTS;
    private String httpRetryDelay = DEFAULT_OIDC_HTTP_RETRY_DELAY;
    private Optional<String> accessDeniedRedirectUrl = Optional.empty();
    private Optional<String> accessDeniedMessage = Optional.empty();
    private boolean disablePkce = false;
    private Optional<String> privateKey = Optional.empty();
    private Optional<String> privateKeyPath = Optional.empty();
    private Optional<String> privateKeyId = Optional.empty();
    private Optional<String> privateKeyJwsAlgorithm = Optional.empty();
    private Optional<String> privateKeyJwtAudience = Optional.empty();
    private Optional<String> certificate = Optional.empty();
    private Optional<String> certificatePath = Optional.empty();
    private Set<String> requiredGroups = Collections.emptySet();

    private static Set<String> parseRequiredGroupsFromConfig(
        final com.typesafe.config.Config configs) {
      return getOptional(configs, OIDC_REQUIRED_GROUPS_CONFIG_PATH)
          .map(
              s ->
                  Arrays.stream(s.split(","))
                      .map(String::trim)
                      .filter(str -> !str.isEmpty())
                      .collect(Collectors.toSet()))
          .orElse(Collections.emptySet());
    }

    private void seedAccessControlFromConfig(final com.typesafe.config.Config configs) {
      requiredGroups = parseRequiredGroupsFromConfig(configs);
      accessDeniedRedirectUrl = nonBlank(getOptional(configs, OIDC_ACCESS_DENIED_REDIRECT_URL));
      accessDeniedMessage = nonBlank(getOptional(configs, OIDC_ACCESS_DENIED_MESSAGE));
    }

    private void overlayAccessControlFromJson() {
      if (jsonNode.has(REQUIRED_GROUPS) && jsonNode.get(REQUIRED_GROUPS).isArray()) {
        final Set<String> parsedGroups = new HashSet<>();
        jsonNode
            .get(REQUIRED_GROUPS)
            .forEach(
                node -> {
                  final String group = node.asText().trim();
                  if (!group.isEmpty()) {
                    parsedGroups.add(group);
                  }
                });
        requiredGroups = parsedGroups;
      }
      // Assign even when blank: clearing the field in the settings UI must override any
      // env-seeded value, mirroring how an empty requiredGroups array clears enforcement above.
      if (jsonNode.has(ACCESS_DENIED_MESSAGE)) {
        accessDeniedMessage = nonBlank(Optional.of(jsonNode.get(ACCESS_DENIED_MESSAGE).asText()));
      }
      if (jsonNode.has(ACCESS_DENIED_REDIRECT_URL)) {
        accessDeniedRedirectUrl =
            nonBlank(Optional.of(jsonNode.get(ACCESS_DENIED_REDIRECT_URL).asText()));
      }
    }

    // Seeded in both the static and the dynamic path, so SSO settings stored in DataHub can use the
    // env key.
    private void seedPrivateKeyJwtFromConfig(final com.typesafe.config.Config configs) {
      privateKey = nonBlank(getOptional(configs, OIDC_PRIVATE_KEY_CONFIG_PATH));
      privateKeyPath = nonBlank(getOptional(configs, OIDC_PRIVATE_KEY_PATH_CONFIG_PATH));
      if (privateKey.isEmpty()) {
        privateKey = readFile(privateKeyPath);
      }
      privateKeyId = nonBlank(getOptional(configs, OIDC_PRIVATE_KEY_ID_CONFIG_PATH));
      privateKeyJwsAlgorithm =
          nonBlank(getOptional(configs, OIDC_PRIVATE_KEY_JWS_ALGORITHM_CONFIG_PATH));
      privateKeyJwtAudience =
          nonBlank(getOptional(configs, OIDC_PRIVATE_KEY_JWT_AUDIENCE_CONFIG_PATH));
      certificatePath = nonBlank(getOptional(configs, OIDC_CERTIFICATE_PATH_CONFIG_PATH));
      certificate = readFile(certificatePath);
    }

    /**
     * Reads a key or certificate file's contents into the configs, so a rotated file makes them
     * differ and the next SSO settings refresh rebuilds the provider. An unreadable file is left to
     * {@link PrivateKeyJwtAuthConfig}, which reports the path.
     */
    private static Optional<String> readFile(final Optional<String> path) {
      if (path.isEmpty()) {
        return Optional.empty();
      }
      try {
        return nonBlank(Optional.of(Files.readString(Path.of(path.get()), StandardCharsets.UTF_8)));
      } catch (IOException | RuntimeException e) {
        return Optional.empty();
      }
    }

    private boolean usesPrivateKeyJwt() {
      return OidcClientAuthentication.usesPrivateKeyJwt(clientAuthenticationMethod);
    }

    /**
     * Collapses a blank value to {@link Optional#empty()} so downstream consumers never see a
     * present-but-empty setting. Without this, a cleared access-denied URL reaches {@link
     * OidcResponseErrorHandler} as {@code Optional.of("")} and redirects denied users to "".
     */
    private static Optional<String> nonBlank(final Optional<String> value) {
      return value.map(String::trim).filter(s -> !s.isEmpty());
    }

    public Builder from(final com.typesafe.config.Config configs) {
      super.from(configs);
      clientId = getRequired(configs, OIDC_CLIENT_ID_CONFIG_PATH);
      clientAuthenticationMethod =
          getOptional(
              configs,
              OIDC_CLIENT_AUTHENTICATION_METHOD_CONFIG_PATH,
              DEFAULT_OIDC_CLIENT_AUTHENTICATION_METHOD);
      clientSecret =
          usesPrivateKeyJwt()
              ? getOptional(configs, OIDC_CLIENT_SECRET_CONFIG_PATH).orElse(null)
              : getRequired(configs, OIDC_CLIENT_SECRET_CONFIG_PATH);
      discoveryUri = getRequired(configs, OIDC_DISCOVERY_URI_CONFIG_PATH);
      userNameClaim =
          getOptional(configs, OIDC_USERNAME_CLAIM_CONFIG_PATH, DEFAULT_OIDC_USERNAME_CLAIM);
      userNameClaimRegex =
          getOptional(
              configs, OIDC_USERNAME_CLAIM_REGEX_CONFIG_PATH, DEFAULT_OIDC_USERNAME_CLAIM_REGEX);
      scope = getOptional(configs, OIDC_SCOPE_CONFIG_PATH, DEFAULT_OIDC_SCOPE);
      clientName = getOptional(configs, OIDC_CLIENT_NAME_CONFIG_PATH, DEFAULT_OIDC_CLIENT_NAME);
      jitProvisioningEnabled =
          Boolean.parseBoolean(
              getOptional(
                  configs,
                  OIDC_JIT_PROVISIONING_ENABLED_CONFIG_PATH,
                  DEFAULT_OIDC_JIT_PROVISIONING_ENABLED));
      preProvisioningRequired =
          Boolean.parseBoolean(
              getOptional(
                  configs,
                  OIDC_PRE_PROVISIONING_REQUIRED_CONFIG_PATH,
                  DEFAULT_OIDC_PRE_PROVISIONING_REQUIRED));
      extractGroupsEnabled =
          Boolean.parseBoolean(
              getOptional(
                  configs, OIDC_EXTRACT_GROUPS_ENABLED, DEFAULT_OIDC_EXTRACT_GROUPS_ENABLED));
      groupsClaimName =
          getOptional(
              configs, OIDC_GROUPS_CLAIM_CONFIG_PATH_CONFIG_PATH, DEFAULT_OIDC_GROUPS_CLAIM);
      responseType = getOptional(configs, OIDC_RESPONSE_TYPE);
      responseMode = getOptional(configs, OIDC_RESPONSE_MODE);
      useNonce = getOptional(configs, OIDC_USE_NONCE).map(Boolean::parseBoolean);
      customParamResource = getOptional(configs, OIDC_CUSTOM_PARAM_RESOURCE);
      readTimeout = getOptional(configs, OIDC_READ_TIMEOUT, DEFAULT_OIDC_READ_TIMEOUT);
      connectTimeout = getOptional(configs, OIDC_CONNECT_TIMEOUT, DEFAULT_OIDC_CONNECT_TIMEOUT);
      extractJwtAccessTokenClaims =
          getOptional(configs, OIDC_EXTRACT_JWT_ACCESS_TOKEN_CLAIMS).map(Boolean::parseBoolean);
      preferredJwsAlgorithm =
          Optional.ofNullable(getOptional(configs, OIDC_PREFERRED_JWS_ALGORITHM, null));
      grantType = Optional.ofNullable(getOptional(configs, OIDC_GRANT_TYPE, null));
      acrValues = Optional.ofNullable(getOptional(configs, OIDC_ACR_VALUES, null));
      httpRetryAttempts =
          getOptional(configs, OIDC_HTTP_RETRY_ATTEMPTS, DEFAULT_OIDC_HTTP_RETRY_ATTEMPTS);
      httpRetryDelay = getOptional(configs, OIDC_HTTP_RETRY_DELAY, DEFAULT_OIDC_HTTP_RETRY_DELAY);
      if (configs.hasPath(OIDC_DISABLE_PKCE)) {
        disablePkce = configs.getBoolean(OIDC_DISABLE_PKCE);
      }
      seedAccessControlFromConfig(configs);
      seedPrivateKeyJwtFromConfig(configs);
      return this;
    }

    public Builder from(final com.typesafe.config.Config configs, final String ssoSettingsJsonStr) {
      super.from(ssoSettingsJsonStr);
      // Seed access-control fields from env/static config first so they survive dynamic SSO
      // refresh when the JSON omits them (see #18591).
      seedAccessControlFromConfig(configs);
      seedPrivateKeyJwtFromConfig(configs);
      if (jsonNode.has(CLIENT_ID)) {
        clientId = jsonNode.get(CLIENT_ID).asText();
      }
      if (jsonNode.has(CLIENT_SECRET)) {
        clientSecret = jsonNode.get(CLIENT_SECRET).asText();
      }
      if (jsonNode.has(DISCOVERY_URI)) {
        discoveryUri = jsonNode.get(DISCOVERY_URI).asText();
      }
      if (jsonNode.has(USER_NAME_CLAIM)) {
        userNameClaim = jsonNode.get(USER_NAME_CLAIM).asText();
      }
      if (jsonNode.has(USER_NAME_CLAIM_REGEX)) {
        userNameClaimRegex = jsonNode.get(USER_NAME_CLAIM_REGEX).asText();
      }
      if (jsonNode.has(SCOPE)) {
        scope = jsonNode.get(SCOPE).asText();
      }
      if (jsonNode.has(CLIENT_NAME)) {
        clientName = jsonNode.get(CLIENT_NAME).asText();
      }
      if (jsonNode.has(CLIENT_AUTHENTICATION_METHOD)) {
        clientAuthenticationMethod = jsonNode.get(CLIENT_AUTHENTICATION_METHOD).asText();
      } else {
        clientAuthenticationMethod =
            getOptional(
                configs,
                OIDC_CLIENT_AUTHENTICATION_METHOD_CONFIG_PATH,
                DEFAULT_OIDC_CLIENT_AUTHENTICATION_METHOD);
      }
      if (jsonNode.has(JIT_PROVISIONING_ENABLED)) {
        jitProvisioningEnabled = jsonNode.get(JIT_PROVISIONING_ENABLED).asBoolean();
      }
      if (jsonNode.has(PRE_PROVISIONING_REQUIRED)) {
        preProvisioningRequired = jsonNode.get(PRE_PROVISIONING_REQUIRED).asBoolean();
      }
      if (jsonNode.has(EXTRACT_GROUPS_ENABLED)) {
        extractGroupsEnabled = jsonNode.get(EXTRACT_GROUPS_ENABLED).asBoolean();
      }
      if (jsonNode.has(GROUPS_CLAIM)) {
        groupsClaimName = jsonNode.get(GROUPS_CLAIM).asText();
      }
      if (jsonNode.has(RESPONSE_TYPE)) {
        responseType = Optional.of(jsonNode.get(RESPONSE_TYPE).asText());
      }
      if (jsonNode.has(RESPONSE_MODE)) {
        responseMode = Optional.of(jsonNode.get(RESPONSE_MODE).asText());
      }
      if (jsonNode.has(USE_NONCE)) {
        useNonce = Optional.of(jsonNode.get(USE_NONCE).asBoolean());
      }
      if (jsonNode.has(READ_TIMEOUT)) {
        readTimeout = jsonNode.get(READ_TIMEOUT).asText();
      }
      if (jsonNode.has(CONNECT_TIMEOUT)) {
        connectTimeout = jsonNode.get(CONNECT_TIMEOUT).asText();
      }
      if (jsonNode.has(EXTRACT_JWT_ACCESS_TOKEN_CLAIMS)) {
        extractJwtAccessTokenClaims =
            Optional.of(jsonNode.get(EXTRACT_JWT_ACCESS_TOKEN_CLAIMS).asBoolean());
      }
      if (jsonNode.has(PREFERRED_JWS_ALGORITHM)) {
        preferredJwsAlgorithm = Optional.of(jsonNode.get(PREFERRED_JWS_ALGORITHM).asText());
      } else {
        preferredJwsAlgorithm =
            Optional.ofNullable(getOptional(configs, OIDC_PREFERRED_JWS_ALGORITHM, null));
      }

      grantType = Optional.ofNullable(getOptional(configs, OIDC_GRANT_TYPE, null));
      acrValues = Optional.ofNullable(getOptional(configs, OIDC_ACR_VALUES, null));

      overlayAccessControlFromJson();

      return this;
    }

    public OidcConfigs build() {
      Objects.requireNonNull(oidcEnabled, "oidcEnabled is required");
      Objects.requireNonNull(clientId, "clientId is required");
      if (!usesPrivateKeyJwt()) {
        Objects.requireNonNull(clientSecret, "clientSecret is required");
      }
      Objects.requireNonNull(discoveryUri, "discoveryUri is required");
      Objects.requireNonNull(authBaseUrl, "authBaseUrl is required");

      return new OidcConfigs(this);
    }
  }
}
