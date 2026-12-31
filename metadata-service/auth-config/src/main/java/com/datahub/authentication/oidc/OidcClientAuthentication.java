package com.datahub.authentication.oidc;

import java.util.Set;
import javax.annotation.Nullable;

/**
 * The rules for how DataHub's OIDC client authenticates to the identity provider. GMS applies them
 * when SSO settings are written, through any API, and the frontend when it loads them, so a
 * configuration that saves also loads.
 */
public final class OidcClientAuthentication {

  public static final String PRIVATE_KEY_JWT = "private_key_jwt";

  /** The private_key_jwt assertion's {@code aud} is the IdP token endpoint (Okta, Ping). */
  public static final String AUDIENCE_TOKEN_ENDPOINT = "token_endpoint";

  /** The private_key_jwt assertion's {@code aud} is the IdP issuer URL (Auth0). */
  public static final String AUDIENCE_ISSUER = "issuer";

  public static final Set<String> AUDIENCES = Set.of(AUDIENCE_TOKEN_ENDPOINT, AUDIENCE_ISSUER);

  private OidcClientAuthentication() {}

  /**
   * True when the method is private_key_jwt, which needs a signing key. Every other method, "none"
   * included, needs the client secret.
   */
  public static boolean usesPrivateKeyJwt(@Nullable final String clientAuthenticationMethod) {
    return clientAuthenticationMethod != null
        && PRIVATE_KEY_JWT.equalsIgnoreCase(clientAuthenticationMethod.trim());
  }

  /** True when the assertion audience is the issuer; a missing value means the token endpoint. */
  public static boolean audienceIsIssuer(@Nullable final String audience) {
    return audience != null && AUDIENCE_ISSUER.equalsIgnoreCase(audience.trim());
  }

  /**
   * Why the settings can't be used, or null when they can: the chosen method's credential must be
   * stored, and the assertion audience, if set, must be a known value.
   */
  @Nullable
  public static String credentialError(
      @Nullable final String clientAuthenticationMethod,
      final boolean hasClientSecret,
      final boolean hasPrivateKey,
      @Nullable final String privateKeyJwtAudience) {
    if (privateKeyJwtAudience != null
        && !AUDIENCES.contains(privateKeyJwtAudience.trim().toLowerCase())) {
      return "The private_key_jwt audience must be one of " + AUDIENCES;
    }
    if (usesPrivateKeyJwt(clientAuthenticationMethod)) {
      return hasPrivateKey
          ? null
          : "A private key is required for private_key_jwt client authentication";
    }
    return hasClientSecret ? null : "A client secret is required";
  }
}
