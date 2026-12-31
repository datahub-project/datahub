package auth.sso.oidc;

import static org.junit.jupiter.api.Assertions.*;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.crypto.ECDSAVerifier;
import com.nimbusds.jose.crypto.RSASSAVerifier;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.nimbusds.oauth2.sdk.auth.PrivateKeyJWT;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import com.typesafe.config.ConfigValueFactory;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.security.interfaces.ECPublicKey;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class PrivateKeyJwtAuthConfigTest {

  private static final URI TOKEN_ENDPOINT = URI.create("https://idp.example.com/oauth2/v1/token");

  private static KeyPair rsaKeyPair;
  private static String rsaPem;
  private static String ecPem;

  @BeforeAll
  static void generateKeys() throws Exception {
    final KeyPairGenerator rsa = KeyPairGenerator.getInstance("RSA");
    rsa.initialize(2048);
    rsaKeyPair = rsa.generateKeyPair();
    rsaPem = toPem(rsaKeyPair.getPrivate().getEncoded());

    final KeyPairGenerator ec = KeyPairGenerator.getInstance("EC");
    ec.initialize(256);
    ecPem = toPem(ec.generateKeyPair().getPrivate().getEncoded());
  }

  private static String toPem(final byte[] pkcs8) {
    return "-----BEGIN PRIVATE KEY-----\n"
        + Base64.getMimeEncoder(64, "\n".getBytes()).encodeToString(pkcs8)
        + "\n-----END PRIVATE KEY-----\n";
  }

  private static Config baseConfig() {
    return ConfigFactory.parseString(
        """
        auth {
          oidc {
            enabled = true
            clientId = "datahub-client"
            discoveryUri = "https://idp.example.com/.well-known/openid-configuration"
            clientAuthenticationMethod = "private_key_jwt"
          }
          baseUrl = "https://datahub.example.com"
        }
        """);
  }

  private static OidcConfigs build(final Config config) {
    return new OidcConfigs.Builder().from(config).build();
  }

  @Test
  void privateKeyJwtNeedsNoClientSecret() {
    final OidcConfigs configs =
        build(
            baseConfig()
                .withValue("auth.oidc.privateKey", ConfigValueFactory.fromAnyRef(rsaPem))
                .withValue("auth.oidc.privateKeyId", ConfigValueFactory.fromAnyRef("key-1")));

    assertTrue(configs.usesPrivateKeyJwt());
    assertNull(configs.getClientSecret());
    assertEquals("key-1", configs.getPrivateKeyId().orElseThrow());
  }

  @Test
  void clientSecretStillRequiredForSecretMethods() {
    final Config config =
        baseConfig()
            .withValue(
                "auth.oidc.clientAuthenticationMethod",
                ConfigValueFactory.fromAnyRef("client_secret_basic"));

    assertThrows(IllegalArgumentException.class, () -> build(config));
  }

  @Test
  void assertionIsSignedForTheTokenEndpointWithAFreshJti() throws Exception {
    final PrivateKeyJwtAuthConfig signer =
        PrivateKeyJwtAuthConfig.from(
            build(
                baseConfig()
                    .withValue("auth.oidc.privateKey", ConfigValueFactory.fromAnyRef(rsaPem))
                    .withValue("auth.oidc.privateKeyId", ConfigValueFactory.fromAnyRef("key-1"))));

    final PrivateKeyJWT first = signer.createAssertion("datahub-client", TOKEN_ENDPOINT);
    final PrivateKeyJWT second = signer.createAssertion("datahub-client", TOKEN_ENDPOINT);

    final SignedJWT jwt = first.getClientAssertion();
    assertEquals(JWSAlgorithm.RS256, jwt.getHeader().getAlgorithm());
    assertEquals("key-1", jwt.getHeader().getKeyID());
    assertTrue(jwt.verify(new RSASSAVerifier((RSAPublicKey) rsaKeyPair.getPublic())));

    final JWTClaimsSet claims = jwt.getJWTClaimsSet();
    assertEquals("datahub-client", claims.getIssuer());
    assertEquals("datahub-client", claims.getSubject());
    assertEquals(List.of(TOKEN_ENDPOINT.toString()), claims.getAudience());
    assertNotNull(claims.getExpirationTime());
    assertNotEquals(claims.getJWTID(), second.getClientAssertion().getJWTClaimsSet().getJWTID());
  }

  @Test
  void keyFileAndSingleLineEscapedPemAreAccepted(@TempDir final Path dir) throws Exception {
    final Path keyFile = dir.resolve("key.pem");
    Files.writeString(keyFile, ecPem);
    final PrivateKeyJwtAuthConfig fromFile =
        PrivateKeyJwtAuthConfig.from(
            build(
                baseConfig()
                    .withValue(
                        "auth.oidc.privateKeyPath",
                        ConfigValueFactory.fromAnyRef(keyFile.toString()))));
    assertEquals(JWSAlgorithm.ES256, fromFile.getJwsAlgorithm());

    final String escaped = rsaPem.replace("\n", "\\n");
    final PrivateKeyJwtAuthConfig fromEscaped =
        PrivateKeyJwtAuthConfig.from(
            build(
                baseConfig()
                    .withValue("auth.oidc.privateKey", ConfigValueFactory.fromAnyRef(escaped))));
    assertEquals(JWSAlgorithm.RS256, fromEscaped.getJwsAlgorithm());
  }

  @Test
  void privateJwkIsAcceptedAndItsKidAndAlgAreUsed() throws Exception {
    final String jwk =
        new RSAKey.Builder((RSAPublicKey) rsaKeyPair.getPublic())
            .privateKey(rsaKeyPair.getPrivate())
            .keyID("okta-kid")
            .algorithm(JWSAlgorithm.RS384)
            .build()
            .toJSONString();

    final PrivateKeyJwtAuthConfig fromJwk =
        PrivateKeyJwtAuthConfig.from(
            build(
                baseConfig()
                    .withValue("auth.oidc.privateKey", ConfigValueFactory.fromAnyRef(jwk))));
    assertEquals("okta-kid", fromJwk.getKeyID());
    assertEquals(JWSAlgorithm.RS384, fromJwk.getJwsAlgorithm());
    assertTrue(
        fromJwk
            .createAssertion("datahub-client", TOKEN_ENDPOINT)
            .getClientAssertion()
            .verify(new RSASSAVerifier((RSAPublicKey) rsaKeyPair.getPublic())));

    // A configured key id wins over the JWK's own, and a one-key JWK set works too.
    final PrivateKeyJwtAuthConfig fromSet =
        PrivateKeyJwtAuthConfig.from(
            build(
                baseConfig()
                    .withValue(
                        "auth.oidc.privateKey",
                        ConfigValueFactory.fromAnyRef("{\"keys\":[" + jwk + "]}"))
                    .withValue("auth.oidc.privateKeyId", ConfigValueFactory.fromAnyRef("other"))));
    assertEquals("other", fromSet.getKeyID());
  }

  @Test
  void p384KeySignsAnAssertionNimbusVerifiesAsEs384() throws Exception {
    final KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
    generator.initialize(new ECGenParameterSpec("secp384r1"));
    final KeyPair p384 = generator.generateKeyPair();

    final PrivateKeyJwtAuthConfig signer =
        PrivateKeyJwtAuthConfig.from(
            build(
                baseConfig()
                    .withValue(
                        "auth.oidc.privateKey",
                        ConfigValueFactory.fromAnyRef(toPem(p384.getPrivate().getEncoded())))));

    assertEquals(JWSAlgorithm.ES384, signer.getJwsAlgorithm());
    final SignedJWT jwt =
        signer.createAssertion("datahub-client", TOKEN_ENDPOINT).getClientAssertion();
    assertTrue(jwt.verify(new ECDSAVerifier((ECPublicKey) p384.getPublic())));
  }

  @Test
  void rotatedKeyFileChangesTheConfigs(@TempDir final Path dir) throws Exception {
    final Path keyFile = dir.resolve("key.pem");
    final Config config =
        baseConfig()
            .withValue(
                "auth.oidc.privateKeyPath", ConfigValueFactory.fromAnyRef(keyFile.toString()));
    Files.writeString(keyFile, rsaPem);
    final OidcConfigs before = build(config);
    Files.writeString(keyFile, ecPem);
    final OidcConfigs after = build(config);

    // SsoManager rebuilds the provider only when the configs differ.
    assertNotEquals(before, after);
    assertEquals(JWSAlgorithm.ES256, PrivateKeyJwtAuthConfig.from(after).getJwsAlgorithm());
  }

  @Test
  void invalidKeySettingsFailFast() {
    assertThrows(
        IllegalArgumentException.class, () -> PrivateKeyJwtAuthConfig.from(build(baseConfig())));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            PrivateKeyJwtAuthConfig.from(
                build(
                    baseConfig()
                        .withValue("auth.oidc.privateKey", ConfigValueFactory.fromAnyRef(rsaPem))
                        .withValue(
                            "auth.oidc.privateKeyJwsAlgorithm",
                            ConfigValueFactory.fromAnyRef("ES256")))));
  }

  /** A private key and its self-signed certificate. */
  private record CertifiedKey(PrivateKey privateKey, X509Certificate certificate) {

    String keyPem() {
      return toPem(privateKey.getEncoded());
    }

    String certificatePem() throws Exception {
      return "-----BEGIN CERTIFICATE-----\n"
          + Base64.getMimeEncoder(64, "\n".getBytes()).encodeToString(certificate.getEncoded())
          + "\n-----END CERTIFICATE-----\n";
    }

    String thumbprint() throws Exception {
      return Base64.getUrlEncoder()
          .withoutPadding()
          .encodeToString(MessageDigest.getInstance("SHA-256").digest(certificate.getEncoded()));
    }
  }

  /** The JDK has no public API that issues certificates, so this runs its keytool. */
  private static CertifiedKey certifiedKey(
      final Path dir, final String name, final String algorithm, final String startDate)
      throws Exception {
    final Path store = dir.resolve(name + ".p12");
    final Path output = dir.resolve(name + ".log");
    final Process keytool =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
                "-genkeypair",
                "-alias",
                "key",
                "-keyalg",
                algorithm,
                "-keysize",
                "RSA".equals(algorithm) ? "2048" : "256",
                "-dname",
                "CN=" + name,
                "-startdate",
                startDate,
                "-validity",
                "30",
                "-storetype",
                "PKCS12",
                "-keystore",
                store.toString(),
                "-storepass",
                "changeit")
            .redirectErrorStream(true)
            .redirectOutput(output.toFile())
            .start();
    assertTrue(keytool.waitFor(60, TimeUnit.SECONDS), "keytool timed out");
    assertEquals(0, keytool.exitValue(), () -> "keytool failed, see " + output);

    final KeyStore keyStore = KeyStore.getInstance(store.toFile(), "changeit".toCharArray());
    return new CertifiedKey(
        (PrivateKey) keyStore.getKey("key", "changeit".toCharArray()),
        (X509Certificate) keyStore.getCertificate("key"));
  }

  private static Config withCertificate(final String key, final Path certificateFile) {
    return baseConfig()
        .withValue("auth.oidc.privateKey", ConfigValueFactory.fromAnyRef(key))
        .withValue(
            "auth.oidc.certificatePath", ConfigValueFactory.fromAnyRef(certificateFile.toString()));
  }

  private static SignedJWT assertion(final Config config) throws Exception {
    return PrivateKeyJwtAuthConfig.from(build(config))
        .createAssertion("datahub-client", TOKEN_ENDPOINT)
        .getClientAssertion();
  }

  @Test
  void certificateAddsItsThumbprintAndChainToTheHeader(@TempDir final Path dir) throws Exception {
    final CertifiedKey rsa = certifiedKey(dir, "rsa", "RSA", "-1d");
    final CertifiedKey ec = certifiedKey(dir, "ec", "EC", "-1d");
    final Path certificateFile = dir.resolve("cert.pem");

    // The second certificate stands in for an intermediate: only the first must match the key.
    Files.writeString(certificateFile, rsa.certificatePem() + ec.certificatePem());
    final SignedJWT rsaJwt = assertion(withCertificate(rsa.keyPem(), certificateFile));
    assertEquals(rsa.thumbprint(), rsaJwt.getHeader().getX509CertSHA256Thumbprint().toString());
    assertEquals(
        List.of(
            Base64.getEncoder().encodeToString(rsa.certificate().getEncoded()),
            Base64.getEncoder().encodeToString(ec.certificate().getEncoded())),
        rsaJwt.getHeader().getX509CertChain().stream().map(Object::toString).toList());
    assertTrue(rsaJwt.verify(new RSASSAVerifier((RSAPublicKey) rsa.certificate().getPublicKey())));

    Files.writeString(certificateFile, ec.certificatePem());
    final SignedJWT ecJwt = assertion(withCertificate(ec.keyPem(), certificateFile));
    assertEquals(ec.thumbprint(), ecJwt.getHeader().getX509CertSHA256Thumbprint().toString());
    assertTrue(ecJwt.verify(new ECDSAVerifier((ECPublicKey) ec.certificate().getPublicKey())));
  }

  @Test
  void assertionWithoutACertificateHasNoCertificateHeaders() throws Exception {
    final SignedJWT jwt =
        assertion(
            baseConfig().withValue("auth.oidc.privateKey", ConfigValueFactory.fromAnyRef(rsaPem)));

    assertNull(jwt.getHeader().getX509CertSHA256Thumbprint());
    assertNull(jwt.getHeader().getX509CertChain());
    assertNull(jwt.getHeader().getKeyID());
  }

  @Test
  void certificateThumbprintIsTheLastChoiceForTheKeyId(@TempDir final Path dir) throws Exception {
    final CertifiedKey rsa = certifiedKey(dir, "rsa", "RSA", "-1d");
    final Path certificateFile = dir.resolve("cert.pem");
    Files.writeString(certificateFile, rsa.certificatePem());
    final String jwk =
        new RSAKey.Builder((RSAPublicKey) rsa.certificate().getPublicKey())
            .privateKey(rsa.privateKey())
            .keyID("jwk-kid")
            .build()
            .toJSONString();

    assertEquals(
        rsa.thumbprint(),
        assertion(withCertificate(rsa.keyPem(), certificateFile)).getHeader().getKeyID());
    assertEquals(
        "jwk-kid", assertion(withCertificate(jwk, certificateFile)).getHeader().getKeyID());
    assertEquals(
        "configured",
        assertion(
                withCertificate(jwk, certificateFile)
                    .withValue(
                        "auth.oidc.privateKeyId", ConfigValueFactory.fromAnyRef("configured")))
            .getHeader()
            .getKeyID());
  }

  @Test
  void unusableCertificateFailsFastAndNamesTheFile(@TempDir final Path dir) throws Exception {
    final CertifiedKey rsa = certifiedKey(dir, "rsa", "RSA", "-1d");
    final Path certificateFile = dir.resolve("cert.pem");
    final Config config = withCertificate(rsaPem, certificateFile);

    // Missing, empty, not a certificate, and the certificate of another key.
    assertCertificateRejected(config, certificateFile);
    for (final String content :
        List.of(
            "",
            "not a certificate",
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
            rsa.certificatePem())) {
      Files.writeString(certificateFile, content);
      assertCertificateRejected(config, certificateFile);
    }
  }

  private static void assertCertificateRejected(final Config config, final Path certificateFile) {
    final OidcConfigs configs = build(config);
    final IllegalArgumentException error =
        assertThrows(IllegalArgumentException.class, () -> PrivateKeyJwtAuthConfig.from(configs));
    assertTrue(error.getMessage().contains(certificateFile.toString()), error.getMessage());
  }

  @Test
  void expiredCertificateIsLeftToTheIdp(@TempDir final Path dir) throws Exception {
    final CertifiedKey expired = certifiedKey(dir, "expired", "RSA", "-90d");
    final Path certificateFile = dir.resolve("cert.pem");
    Files.writeString(certificateFile, expired.certificatePem());

    assertEquals(
        expired.thumbprint(),
        assertion(withCertificate(expired.keyPem(), certificateFile))
            .getHeader()
            .getX509CertSHA256Thumbprint()
            .toString());
  }

  @Test
  void renewedCertificateFileChangesTheConfigs(@TempDir final Path dir) throws Exception {
    final Path certificateFile = dir.resolve("cert.pem");
    final Config config = withCertificate(rsaPem, certificateFile);
    Files.writeString(certificateFile, "first");
    final OidcConfigs before = build(config);
    Files.writeString(certificateFile, "second");

    // SsoManager rebuilds the provider only when the configs differ.
    assertNotEquals(before, build(config));
  }

  @Test
  void unknownAudienceIsRejected() {
    final Config invalid =
        baseConfig()
            .withValue("auth.oidc.privateKey", ConfigValueFactory.fromAnyRef(rsaPem))
            .withValue(
                "auth.oidc.privateKeyJwtAudience",
                ConfigValueFactory.fromAnyRef("https://tenant.auth0.com/"));

    assertThrows(
        IllegalArgumentException.class, () -> PrivateKeyJwtAuthConfig.from(build(invalid)));
  }

  @Test
  void dynamicSsoSettingsPreserveEnvClientAuthenticationMethod() {
    final Config envConfig =
        baseConfig().withValue("auth.oidc.privateKey", ConfigValueFactory.fromAnyRef(rsaPem));
    final String jsonWithoutMethod =
        "{\"baseUrl\":\"http://localhost:9002\",\"oidcEnabled\":true,"
            + "\"clientId\":\"client-1\",\"clientSecret\":\"stored-secret\","
            + "\"discoveryUri\":\"https://idp.example.com/.well-known/openid-configuration\"}";

    final OidcConfigs preserved =
        new OidcConfigs.Builder().from(envConfig, jsonWithoutMethod).build();
    assertTrue(preserved.usesPrivateKeyJwt());

    final String jsonWithMethod =
        "{\"baseUrl\":\"http://localhost:9002\",\"oidcEnabled\":true,"
            + "\"clientId\":\"client-1\",\"clientSecret\":\"stored-secret\","
            + "\"discoveryUri\":\"https://idp.example.com/.well-known/openid-configuration\","
            + "\"clientAuthenticationMethod\":\"client_secret_post\"}";

    final OidcConfigs overridden =
        new OidcConfigs.Builder().from(envConfig, jsonWithMethod).build();
    assertEquals("client_secret_post", overridden.getClientAuthenticationMethod());
  }
}
