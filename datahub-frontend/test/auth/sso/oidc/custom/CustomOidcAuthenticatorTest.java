package auth.sso.oidc.custom;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import auth.sso.oidc.OidcConfigs;
import auth.sso.oidc.OidcProvider;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.oauth2.sdk.AuthorizationCode;
import com.nimbusds.oauth2.sdk.AuthorizationCodeGrant;
import com.nimbusds.oauth2.sdk.TokenRequest;
import com.nimbusds.oauth2.sdk.auth.ClientAuthenticationMethod;
import com.nimbusds.oauth2.sdk.auth.PrivateKeyJWT;
import com.nimbusds.oauth2.sdk.id.Audience;
import com.nimbusds.oauth2.sdk.id.Issuer;
import com.nimbusds.openid.connect.sdk.SubjectType;
import com.nimbusds.openid.connect.sdk.op.OIDCProviderMetadata;
import com.typesafe.config.ConfigFactory;
import com.typesafe.config.ConfigValueFactory;
import java.net.URI;
import java.security.KeyPairGenerator;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pac4j.core.context.CallContext;
import org.pac4j.core.context.WebContext;
import org.pac4j.core.context.session.SessionStore;
import org.pac4j.core.credentials.Credentials;
import org.pac4j.core.exception.TechnicalException;
import org.pac4j.oidc.client.OidcClient;
import org.pac4j.oidc.config.OidcConfiguration;
import org.pac4j.oidc.credentials.OidcCredentials;
import org.pac4j.oidc.metadata.OidcOpMetadataResolver;
import org.pac4j.oidc.metadata.StaticOidcOpMetadataResolver;

public class CustomOidcAuthenticatorTest {

  private OidcConfiguration configuration;
  private OidcConfigs oidcConfigs;
  private CustomOidcAuthenticator authenticator;
  private OidcClient client;
  private CallContext callContext;
  private WebContext webContext;
  private SessionStore sessionStore;
  private OidcOpMetadataResolver metadataResolver;
  private OIDCProviderMetadata providerMetadata;

  @BeforeEach
  void setUp() throws Exception {
    configuration = mock(OidcConfiguration.class);
    oidcConfigs = mock(OidcConfigs.class);
    client = mock(OidcClient.class);
    webContext = mock(WebContext.class);
    sessionStore = mock(SessionStore.class);
    callContext = new CallContext(webContext, sessionStore);

    when(client.getConfiguration()).thenReturn(configuration);
    when(oidcConfigs.getHttpRetryAttempts()).thenReturn("3");
    when(oidcConfigs.getHttpRetryDelay()).thenReturn("100");

    // Mock the configuration to return valid values
    when(configuration.getClientId()).thenReturn("test-client-id");
    when(configuration.getSecret()).thenReturn("test-secret");

    // Mock the metadata resolver to avoid initialization issues
    metadataResolver = mock(OidcOpMetadataResolver.class);
    providerMetadata = mock(OIDCProviderMetadata.class);
    when(configuration.getOpMetadataResolver()).thenReturn(metadataResolver);
    when(metadataResolver.load()).thenReturn(providerMetadata);

    authenticator = new CustomOidcAuthenticator(client, oidcConfigs);
  }

  @Test
  void testLoadWithRetrySuccessOnFirstAttempt() throws Exception {
    OIDCProviderMetadata expectedMetadata = mock(OIDCProviderMetadata.class);
    when(metadataResolver.load()).thenReturn(expectedMetadata);

    OIDCProviderMetadata result = authenticator.loadWithRetry();

    assertNotNull(result);
    assertEquals(expectedMetadata, result);
    // Constructor calls loadWithRetry() once, test calls it once more
    verify(metadataResolver, times(2)).load();
  }

  @Test
  void testLoadWithRetryRetriesOnFailure() throws Exception {
    OIDCProviderMetadata expectedMetadata = mock(OIDCProviderMetadata.class);

    // Reset the mock to start fresh for this test
    reset(metadataResolver);

    // First two calls fail, third succeeds
    when(metadataResolver.load())
        .thenThrow(new RuntimeException("Network error"))
        .thenThrow(new RuntimeException("Network error"))
        .thenReturn(expectedMetadata);

    OIDCProviderMetadata result = authenticator.loadWithRetry();

    assertNotNull(result);
    assertEquals(expectedMetadata, result);
    // Test calls it 3 times (2 failures + 1 success)
    verify(metadataResolver, times(3)).load();
  }

  @Test
  void testLoadWithRetryFailsAfterMaxAttempts() throws Exception {
    // Reset the mock to start fresh for this test
    reset(metadataResolver);

    when(metadataResolver.load()).thenThrow(new RuntimeException("Persistent network error"));

    assertThrows(
        RuntimeException.class,
        () -> {
          authenticator.loadWithRetry();
        });

    // Test calls it 3 times (all failures)
    verify(metadataResolver, times(3)).load();
  }

  @Test
  void testValidateWithInvalidCredentials() throws Exception {
    OidcCredentials credentials = mock(OidcCredentials.class);
    when(credentials.getCode()).thenReturn(null); // Invalid - no auth code

    Optional<Credentials> result = authenticator.validate(callContext, credentials);

    // When code is null, the method returns the credentials object (not empty)
    assertTrue(result.isPresent());
    assertEquals(credentials, result.get());
  }

  @Test
  void testValidateWithNullCredentials() throws Exception {
    // The validate method doesn't handle null credentials gracefully, so we expect an exception
    assertThrows(
        NullPointerException.class,
        () -> {
          authenticator.validate(callContext, null);
        });
  }

  @Test
  void testConstructorInitializesCorrectly() {
    assertNotNull(authenticator);
  }

  private static final URI TOKEN_ENDPOINT = URI.create("https://idp.example.com/token");
  private static final AuthorizationCodeGrant GRANT =
      new AuthorizationCodeGrant(
          new AuthorizationCode("code"), URI.create("https://datahub.example.com/callback/oidc"));

  /**
   * IdP metadata with a token endpoint but no pushed authorization request (PAR) endpoint, issued
   * by an Auth0-style tenant URL with a trailing slash.
   */
  private static OIDCProviderMetadata metadata(final ClientAuthenticationMethod... authMethods) {
    final OIDCProviderMetadata metadata =
        new OIDCProviderMetadata(
            new Issuer("https://idp.example.com/"),
            List.of(SubjectType.PUBLIC),
            URI.create("https://idp.example.com/keys"));
    metadata.setAuthorizationEndpointURI(URI.create("https://idp.example.com/authorize"));
    metadata.setTokenEndpointURI(TOKEN_ENDPOINT);
    metadata.setTokenEndpointAuthMethods(List.of(authMethods));
    metadata.setIDTokenJWSAlgs(List.of(JWSAlgorithm.RS256));
    return metadata;
  }

  /**
   * The real pac4j client for a private_key_jwt setup, with its metadata loaded the way pac4j loads
   * it, so pac4j builds its token and PAR client authentications. PKCE is off to cover pac4j's
   * other check: it demands a secret unless it knows the method.
   */
  private static CustomOidcClient privateKeyClient(
      final OIDCProviderMetadata metadata, final String extraOidcConfig) throws Exception {
    final KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(2048);
    final String pem =
        "-----BEGIN PRIVATE KEY-----\n"
            + Base64.getEncoder()
                .encodeToString(generator.generateKeyPair().getPrivate().getEncoded())
            + "\n-----END PRIVATE KEY-----";
    final OidcConfigs keyConfigs =
        new OidcConfigs.Builder()
            .from(
                ConfigFactory.parseString(
                        """
                        auth {
                          oidc {
                            enabled = true
                            clientId = "datahub-client"
                            discoveryUri = "https://idp.example.com/.well-known/openid-configuration"
                            clientAuthenticationMethod = "private_key_jwt"
                            disablePkce = true
                            %s
                          }
                          baseUrl = "https://datahub.example.com"
                        }
                        """
                            .formatted(extraOidcConfig))
                    .withValue("auth.oidc.privateKey", ConfigValueFactory.fromAnyRef(pem)))
            .build();

    final CustomOidcClient keyClient = (CustomOidcClient) new OidcProvider(keyConfigs).client();
    final OidcConfiguration keyConfiguration = keyClient.getConfiguration();
    final StaticOidcOpMetadataResolver resolver =
        new StaticOidcOpMetadataResolver(keyConfiguration, metadata);
    keyConfiguration.setOpMetadataResolver(resolver);
    assertNull(keyConfiguration.getPrivateKeyJwtClientAuthnMethodConfig());
    assertNull(keyConfiguration.getSecret());
    resolver.init();
    return keyClient;
  }

  /**
   * pac4j's metadata resolver builds a client authentication for the PAR endpoint too; given the
   * private key, that threw on a missing endpoint and broke sign-in. The key now stays out of
   * pac4j, and our authenticator signs a fresh assertion for each token request.
   */
  @Test
  void testPrivateKeyJwtWorksWithoutParEndpointAndSignsFreshAssertions() throws Exception {
    final OIDCProviderMetadata metadata = metadata(ClientAuthenticationMethod.PRIVATE_KEY_JWT);
    assertNull(metadata.getPushedAuthorizationRequestEndpointURI());
    final CustomOidcClient keyClient = privateKeyClient(metadata, "");

    keyClient.init();
    final CustomOidcAuthenticator keyAuthenticator =
        (CustomOidcAuthenticator) keyClient.getAuthenticator();
    final TokenRequest first = keyAuthenticator.createTokenRequest(GRANT);
    final TokenRequest second = keyAuthenticator.createTokenRequest(GRANT);

    assertEquals(TOKEN_ENDPOINT, first.getEndpointURI());
    final PrivateKeyJWT firstAssertion =
        assertInstanceOf(PrivateKeyJWT.class, first.getClientAuthentication());
    final PrivateKeyJWT secondAssertion =
        assertInstanceOf(PrivateKeyJWT.class, second.getClientAuthentication());
    assertEquals("datahub-client", firstAssertion.getClientID().getValue());
    assertEquals(
        List.of(new Audience(TOKEN_ENDPOINT)),
        firstAssertion.getJWTAuthenticationClaimsSet().getAudience());
    assertNotEquals(
        firstAssertion.getJWTAuthenticationClaimsSet().getJWTID(),
        secondAssertion.getJWTAuthenticationClaimsSet().getJWTID());
  }

  /** Auth0 expects its tenant URL (the issuer, trailing slash included) as the audience. */
  @Test
  void testIssuerAudienceUsesTheIssuerUrl() throws Exception {
    final CustomOidcClient keyClient =
        privateKeyClient(
            metadata(ClientAuthenticationMethod.PRIVATE_KEY_JWT),
            "privateKeyJwtAudience = \"issuer\"");
    keyClient.init();
    final TokenRequest request =
        ((CustomOidcAuthenticator) keyClient.getAuthenticator()).createTokenRequest(GRANT);

    assertEquals(TOKEN_ENDPOINT, request.getEndpointURI());
    assertEquals(
        List.of(new Audience("https://idp.example.com/")),
        assertInstanceOf(PrivateKeyJWT.class, request.getClientAuthentication())
            .getJWTAuthenticationClaimsSet()
            .getAudience());
  }

  @Test
  void testPrivateKeyJwtIsRefusedWhenTheIdpDoesNotAdvertiseIt() throws Exception {
    final CustomOidcClient keyClient =
        privateKeyClient(metadata(ClientAuthenticationMethod.CLIENT_SECRET_BASIC), "");
    assertThrows(TechnicalException.class, keyClient::init);
  }
}
