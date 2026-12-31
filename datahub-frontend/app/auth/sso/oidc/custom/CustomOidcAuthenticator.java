package auth.sso.oidc.custom;

import auth.sso.oidc.OidcConfigs;
import auth.sso.oidc.PrivateKeyJwtAuthConfig;
import com.nimbusds.jose.JOSEException;
import com.nimbusds.oauth2.sdk.AuthorizationCode;
import com.nimbusds.oauth2.sdk.AuthorizationCodeGrant;
import com.nimbusds.oauth2.sdk.AuthorizationGrant;
import com.nimbusds.oauth2.sdk.ParseException;
import com.nimbusds.oauth2.sdk.Scope;
import com.nimbusds.oauth2.sdk.TokenErrorResponse;
import com.nimbusds.oauth2.sdk.TokenRequest;
import com.nimbusds.oauth2.sdk.TokenResponse;
import com.nimbusds.oauth2.sdk.auth.ClientAuthentication;
import com.nimbusds.oauth2.sdk.auth.ClientAuthenticationMethod;
import com.nimbusds.oauth2.sdk.auth.ClientSecretBasic;
import com.nimbusds.oauth2.sdk.auth.ClientSecretPost;
import com.nimbusds.oauth2.sdk.auth.Secret;
import com.nimbusds.oauth2.sdk.http.HTTPRequest;
import com.nimbusds.oauth2.sdk.http.HTTPResponse;
import com.nimbusds.oauth2.sdk.id.ClientID;
import com.nimbusds.oauth2.sdk.pkce.CodeVerifier;
import com.nimbusds.openid.connect.sdk.OIDCTokenResponse;
import com.nimbusds.openid.connect.sdk.OIDCTokenResponseParser;
import com.nimbusds.openid.connect.sdk.op.OIDCProviderMetadata;
import com.nimbusds.openid.connect.sdk.token.OIDCTokens;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.pac4j.core.context.CallContext;
import org.pac4j.core.context.WebContext;
import org.pac4j.core.credentials.Credentials;
import org.pac4j.core.exception.TechnicalException;
import org.pac4j.core.util.CommonHelper;
import org.pac4j.oidc.client.OidcClient;
import org.pac4j.oidc.config.OidcConfiguration;
import org.pac4j.oidc.credentials.OidcCredentials;
import org.pac4j.oidc.credentials.authenticator.OidcAuthenticator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CustomOidcAuthenticator extends OidcAuthenticator {

  private static final Logger logger = LoggerFactory.getLogger(CustomOidcAuthenticator.class);

  private static final Collection<ClientAuthenticationMethod> SUPPORTED_METHODS =
      Arrays.asList(
          ClientAuthenticationMethod.CLIENT_SECRET_POST,
          ClientAuthenticationMethod.CLIENT_SECRET_BASIC,
          ClientAuthenticationMethod.NONE);

  private final ClientAuthentication clientAuthentication;
  private final OidcConfigs oidcConfigs;
  // Set when the client authenticates with private_key_jwt; pac4j itself never holds the key.
  @Nullable private final PrivateKeyJwtAuthConfig privateKeyJwt;

  public CustomOidcAuthenticator(final OidcClient client, final OidcConfigs oidcConfigs) {
    super(client.getConfiguration(), client);
    this.oidcConfigs = oidcConfigs;

    // check authentication methods
    OIDCProviderMetadata providerMetadata;
    try {
      providerMetadata = loadWithRetry();
    } catch (TechnicalException e) {
      logger.error(
          "Could not resolve identity provider's remote configuration from DiscoveryURI: {}",
          configuration.getDiscoveryURI());
      throw e;
    }

    List<ClientAuthenticationMethod> metadataMethods =
        providerMetadata.getTokenEndpointAuthMethods();

    if (oidcConfigs.usesPrivateKeyJwt()) {
      if (CommonHelper.isNotEmpty(metadataMethods)
          && !metadataMethods.contains(ClientAuthenticationMethod.PRIVATE_KEY_JWT)) {
        throw new TechnicalException(
            "The identity provider does not support private_key_jwt according to its metadata ("
                + metadataMethods
                + ").");
      }
      privateKeyJwt = PrivateKeyJwtAuthConfig.from(oidcConfigs);
      clientAuthentication = null; // Signed per request in createTokenRequest.
      return;
    }
    privateKeyJwt = null;

    final ClientAuthenticationMethod preferredMethod =
        getPreferredAuthenticationMethod(configuration);

    final ClientAuthenticationMethod chosenMethod;
    if (CommonHelper.isNotEmpty(metadataMethods)) {
      if (preferredMethod != null) {
        if (ClientAuthenticationMethod.NONE.equals(preferredMethod)
            || metadataMethods.contains(preferredMethod)) {
          chosenMethod = preferredMethod;
        } else {
          throw new TechnicalException(
              "Preferred authentication method ("
                  + preferredMethod
                  + ") not supported "
                  + "by provider according to provider metadata ("
                  + metadataMethods
                  + ").");
        }
      } else {
        chosenMethod = firstSupportedMethod(metadataMethods);
      }
    } else {
      chosenMethod =
          preferredMethod != null ? preferredMethod : ClientAuthenticationMethod.getDefault();
      logger.info(
          "Provider metadata does not provide Token endpoint authentication methods. Using: {}",
          chosenMethod);
    }

    final ClientID clientID = new ClientID(configuration.getClientId());
    if (ClientAuthenticationMethod.CLIENT_SECRET_POST.equals(chosenMethod)) {
      final Secret secret = new Secret(configuration.getSecret());
      clientAuthentication = new ClientSecretPost(clientID, secret);
    } else if (ClientAuthenticationMethod.CLIENT_SECRET_BASIC.equals(chosenMethod)) {
      final Secret secret = new Secret(configuration.getSecret());
      clientAuthentication = new ClientSecretBasic(clientID, secret);
    } else if (ClientAuthenticationMethod.NONE.equals(chosenMethod)) {
      clientAuthentication = null; // No client authentication in none mode
    } else {
      throw new TechnicalException("Unsupported client authentication method: " + chosenMethod);
    }
  }

  /**
   * The preferred {@link ClientAuthenticationMethod} specified in the given {@link
   * OidcConfiguration}, or <code>null</code> meaning that the a provider-supported method should be
   * chosen.
   */
  private static ClientAuthenticationMethod getPreferredAuthenticationMethod(
      OidcConfiguration config) {
    final ClientAuthenticationMethod configurationMethod = config.getClientAuthenticationMethod();
    if (configurationMethod == null) {
      return null;
    }

    if (!SUPPORTED_METHODS.contains(configurationMethod)) {
      throw new TechnicalException(
          "Configured authentication method (" + configurationMethod + ") is not supported.");
    }

    return configurationMethod;
  }

  /**
   * The first {@link ClientAuthenticationMethod} from the given list of methods that is supported
   * by this implementation.
   *
   * @throws TechnicalException if none of the provider-supported methods is supported.
   */
  private static ClientAuthenticationMethod firstSupportedMethod(
      final List<ClientAuthenticationMethod> metadataMethods) {
    Optional<ClientAuthenticationMethod> firstSupported =
        metadataMethods.stream().filter((m) -> SUPPORTED_METHODS.contains(m)).findFirst();
    if (firstSupported.isPresent()) {
      return firstSupported.get();
    } else {
      throw new TechnicalException(
          "None of the Token endpoint provider metadata authentication methods are supported: "
              + metadataMethods);
    }
  }

  /**
   * For private_key_jwt, signs a new assertion for every token request (code exchange and refresh).
   * pac4j's default reuses one assertion until near expiry, and IdPs that enforce {@code jti}
   * replay (Okta) then refuse a second login within that window.
   */
  @Override
  protected TokenRequest createTokenRequest(final AuthorizationGrant grant) {
    if (privateKeyJwt == null) {
      return super.createTokenRequest(grant);
    }
    final OIDCProviderMetadata metadata = configuration.getOpMetadataResolver().load();
    final URI tokenEndpoint = metadata.getTokenEndpointURI();
    // Okta and Ping expect the token endpoint as the audience; Auth0 expects its tenant
    // URL, which is the issuer (with its trailing slash).
    final URI audience =
        oidcConfigs.privateKeyJwtAudienceIsIssuer()
            ? URI.create(metadata.getIssuer().getValue())
            : tokenEndpoint;
    try {
      return new TokenRequest(
          tokenEndpoint,
          privateKeyJwt.createAssertion(configuration.getClientId(), audience),
          grant,
          Scope.parse(configuration.getScope()));
    } catch (JOSEException e) {
      throw new TechnicalException("Cannot sign the private_key_jwt client assertion", e);
    }
  }

  @Override
  public Optional<Credentials> validate(CallContext ctx, Credentials cred) {
    OidcCredentials credentials = (OidcCredentials) cred;
    WebContext context = ctx.webContext();

    final AuthorizationCode code = credentials.toAuthorizationCode();
    // if we have a code
    if (code != null) {
      try {
        final String computedCallbackUrl = client.computeFinalCallbackUrl(context);
        CodeVerifier verifier =
            (CodeVerifier)
                configuration
                    .getValueRetriever()
                    .retrieve(ctx, client.getCodeVerifierSessionAttributeName(), client)
                    .orElse(null);
        // Token request with retry
        final OIDCTokenResponse tokenSuccessResponse =
            executeTokenRequestWithRetry(code, computedCallbackUrl, verifier);

        // save tokens in credentials
        final OIDCTokens oidcTokens = tokenSuccessResponse.getOIDCTokens();
        credentials.setAccessTokenObject(oidcTokens.getAccessToken());

        // Only set refresh token if it exists
        if (oidcTokens.getRefreshToken() != null) {
          credentials.setRefreshTokenObject(oidcTokens.getRefreshToken());
        }

        if (oidcTokens.getIDToken() != null) {
          credentials.setIdToken(oidcTokens.getIDToken().getParsedString());
        }

      } catch (final URISyntaxException | IOException | ParseException e) {
        throw new TechnicalException(e);
      }
    }

    return Optional.ofNullable(cred);
  }

  // Simple retry with exponential backoff
  public OIDCProviderMetadata loadWithRetry() {
    int maxAttempts = 3;
    long initialDelay = 1000; // 1 second

    for (int attempt = 1; attempt <= maxAttempts; attempt++) {
      try {
        OIDCProviderMetadata providerMetadata = configuration.getOpMetadataResolver().load();
        return Objects.requireNonNull(providerMetadata);
      } catch (RuntimeException e) {
        if (attempt == maxAttempts) {
          throw e; // Rethrow on final attempt
        }
        try {
          // Exponential backoff
          Thread.sleep(initialDelay * (long) Math.pow(2, attempt - 1));
        } catch (InterruptedException ie) {
          Thread.currentThread().interrupt();
          throw new RuntimeException("Retry interrupted", ie);
        }
        logger.warn("Retry attempt {} of {} failed", attempt, maxAttempts, e);
      }
    }
    throw new RuntimeException(
        "Failed to load provider metadata after " + maxAttempts + " attempts");
  }

  // Retry logic for token request with exponential backoff
  private OIDCTokenResponse executeTokenRequestWithRetry(
      AuthorizationCode code, String computedCallbackUrl, CodeVerifier verifier)
      throws URISyntaxException, IOException, ParseException {
    int maxAttempts = Integer.parseInt(oidcConfigs.getHttpRetryAttempts());
    long initialDelay = Long.parseLong(oidcConfigs.getHttpRetryDelay());

    for (int attempt = 1; attempt <= maxAttempts; attempt++) {
      try {
        // Token request
        final TokenRequest request =
            createTokenRequest(
                new AuthorizationCodeGrant(code, new URI(computedCallbackUrl), verifier));
        HTTPRequest tokenHttpRequest = request.toHTTPRequest();
        tokenHttpRequest.setConnectTimeout(configuration.getConnectTimeout());
        tokenHttpRequest.setReadTimeout(configuration.getReadTimeout());

        HTTPResponse httpResponse = null;
        final long exchangeStartedAtNanos = System.nanoTime();
        try {
          httpResponse = tokenHttpRequest.send();

          final TokenResponse response = OIDCTokenResponseParser.parse(httpResponse);
          if (response instanceof TokenErrorResponse tokenError) {
            // The IdP's error_description names the failing check (for example "The
            // client_assertion JWT kid is invalid"); the code alone ("invalid_client") does not.
            throw new TechnicalException(
                "Bad token response, error="
                    + tokenError.getErrorObject().getCode()
                    + ", description="
                    + tokenError.getErrorObject().getDescription());
          }
          logger.debug("Token response successful");
          return (OIDCTokenResponse) response;
        } finally {
          // Timeouts throw before a response exists. Log the duration either way, and the status
          // when the IdP answered, without the body (it contains access and ID tokens).
          logger.info(
              "OIDC code-for-token exchange completed in {} ms status={}",
              TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - exchangeStartedAtNanos),
              httpResponse == null ? "none" : httpResponse.getStatusCode());
        }

      } catch (IOException | ParseException | TechnicalException e) {
        if (attempt == maxAttempts) {
          throw e; // Rethrow on final attempt
        }
        try {
          // Exponential backoff
          Thread.sleep(initialDelay * (long) Math.pow(2, attempt - 1));
        } catch (InterruptedException ie) {
          Thread.currentThread().interrupt();
          throw new RuntimeException("Token request retry interrupted", ie);
        }
        logger.warn("Token request retry attempt {} of {} failed", attempt, maxAttempts, e);
      }
    }
    throw new RuntimeException(
        "Failed to execute token request after " + maxAttempts + " attempts");
  }
}
