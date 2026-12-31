package auth.sso.oidc;

import com.datahub.authentication.oidc.OidcClientAuthentication;
import com.datahub.authentication.oidc.OidcSigningKey;
import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.util.Base64;
import com.nimbusds.jose.util.Base64URL;
import com.nimbusds.jose.util.X509CertUtils;
import com.nimbusds.oauth2.sdk.auth.PrivateKeyJWT;
import com.nimbusds.oauth2.sdk.id.ClientID;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

/**
 * Signing key for the OIDC {@code private_key_jwt} client authentication method (RFC 7523 §2.2,
 * OIDC Core §9). DataHub signs a short-lived assertion with this key instead of sending a client
 * secret, and the IdP checks it against the public key registered for the client.
 *
 * <p>The key is parsed by {@link OidcSigningKey}, the same parser GMS checks a saved key with, so a
 * key that saves always loads here. pac4j is never given this key: its metadata resolver would
 * build assertions of its own, including one for the pushed authorization request endpoint, which
 * fails when the IdP doesn't advertise that endpoint.
 *
 * <p>With the key's X.509 certificate configured, the assertion header also carries its thumbprint
 * ({@code x5t#S256}) and chain ({@code x5c}), which Microsoft Entra ID needs to find the key.
 */
@Slf4j
@Getter
public class PrivateKeyJwtAuthConfig {

  private final JWSAlgorithm jwsAlgorithm;
  private final PrivateKey privateKey;
  @Nullable private final String keyID;
  @Nullable private final List<Base64> certificateChain;
  @Nullable private final Base64URL certificateThumbprint;

  private PrivateKeyJwtAuthConfig(
      @Nonnull final JWSAlgorithm jwsAlgorithm,
      @Nonnull final PrivateKey privateKey,
      @Nullable final String keyID,
      @Nullable final List<Base64> certificateChain,
      @Nullable final Base64URL certificateThumbprint) {
    this.jwsAlgorithm = jwsAlgorithm;
    this.privateKey = privateKey;
    this.keyID = keyID;
    this.certificateChain = certificateChain;
    this.certificateThumbprint = certificateThumbprint;
  }

  /**
   * Builds the signing config from {@link OidcConfigs}. The key is a PKCS#8 PEM ("BEGIN PRIVATE
   * KEY") or a private JWK (JSON, as Okta and other IdPs hand it out), given inline or as a file
   * path. The configured key id and algorithm win over a JWK's own {@code kid} and {@code alg}.
   * With neither key id, a configured certificate's SHA-256 thumbprint is used.
   *
   * @throws IllegalArgumentException when no key is configured, it can't be parsed, the algorithm
   *     does not fit the key, or a configured certificate can't be read or is not the key's
   */
  @Nonnull
  public static PrivateKeyJwtAuthConfig from(@Nonnull final OidcConfigs configs) {
    configs
        .getPrivateKeyJwtAudience()
        .ifPresent(
            audience -> {
              if (!OidcClientAuthentication.AUDIENCES.contains(
                  audience.trim().toLowerCase(Locale.ROOT))) {
                throw new IllegalArgumentException(
                    "The private_key_jwt audience must be one of "
                        + OidcClientAuthentication.AUDIENCES);
              }
            });
    final OidcSigningKey key =
        OidcSigningKey.parse(readKey(configs), configs.getPrivateKeyJwsAlgorithm().orElse(null));
    final JWSAlgorithm algorithm = JWSAlgorithm.parse(key.algorithm());
    final String keyId = configs.getPrivateKeyId().orElse(key.keyId());
    if (configs.getCertificatePath().isEmpty()) {
      return new PrivateKeyJwtAuthConfig(algorithm, key.privateKey(), keyId, null, null);
    }

    final String path = configs.getCertificatePath().get();
    final List<X509Certificate> chain = parseCertificates(readCertificate(configs, path), path);
    final X509Certificate leaf = chain.get(0);
    if (!key.matches(leaf.getPublicKey())) {
      throw new IllegalArgumentException(
          "The first certificate in " + path + " does not belong to the OIDC private key");
    }
    warnIfNotValidNow(leaf, path);
    final Base64URL thumbprint = X509CertUtils.computeSHA256Thumbprint(leaf);
    return new PrivateKeyJwtAuthConfig(
        algorithm,
        key.privateKey(),
        keyId != null ? keyId : thumbprint.toString(),
        encode(chain),
        thumbprint);
  }

  /**
   * A new assertion for one token request: {@code iss} and {@code sub} are the client id, {@code
   * aud} is the given audience (the token endpoint, or the issuer for Auth0), with a fresh {@code
   * jti}. IdPs such as Okta refuse a reused {@code jti}, so assertions must never be shared between
   * requests.
   */
  @Nonnull
  public PrivateKeyJWT createAssertion(@Nonnull final String clientId, @Nonnull final URI audience)
      throws JOSEException {
    return new PrivateKeyJWT(
        new ClientID(clientId),
        audience,
        jwsAlgorithm,
        privateKey,
        keyID,
        certificateChain,
        certificateThumbprint,
        null);
  }

  private static String readKey(final OidcConfigs configs) {
    if (configs.getPrivateKey().isPresent()) {
      return configs.getPrivateKey().get();
    }
    if (configs.getPrivateKeyPath().isPresent()) {
      final String path = configs.getPrivateKeyPath().get();
      try {
        return Files.readString(Path.of(path), StandardCharsets.UTF_8);
      } catch (IOException e) {
        throw new IllegalArgumentException(
            "Cannot read the OIDC private_key_jwt key file " + path, e);
      }
    }
    throw new IllegalArgumentException(
        "OIDC client authentication method private_key_jwt needs a signing key: set"
            + " AUTH_OIDC_PRIVATE_KEY or AUTH_OIDC_PRIVATE_KEY_PATH");
  }

  private static String readCertificate(final OidcConfigs configs, final String path) {
    if (configs.getCertificate().isPresent()) {
      return configs.getCertificate().get();
    }
    try {
      return Files.readString(Path.of(path), StandardCharsets.UTF_8);
    } catch (IOException | RuntimeException e) {
      throw new IllegalArgumentException("Cannot read the OIDC certificate file " + path, e);
    }
  }

  private static List<X509Certificate> parseCertificates(final String pem, final String path) {
    final List<X509Certificate> chain = new ArrayList<>();
    try {
      for (final Certificate certificate :
          CertificateFactory.getInstance("X.509")
              .generateCertificates(
                  new ByteArrayInputStream(pem.getBytes(StandardCharsets.UTF_8)))) {
        chain.add((X509Certificate) certificate);
      }
    } catch (CertificateException e) {
      throw new IllegalArgumentException(
          "The OIDC certificate file " + path + " is not a PEM X.509 certificate", e);
    }
    if (chain.isEmpty()) {
      throw new IllegalArgumentException(
          "The OIDC certificate file " + path + " holds no certificate");
    }
    return chain;
  }

  private static List<Base64> encode(final List<X509Certificate> chain) {
    final List<Base64> encoded = new ArrayList<>();
    for (final X509Certificate certificate : chain) {
      try {
        encoded.add(Base64.encode(certificate.getEncoded()));
      } catch (CertificateException e) {
        throw new IllegalArgumentException("Cannot encode the OIDC certificate", e);
      }
    }
    return List.copyOf(encoded);
  }

  /** Only a warning: whether an expired certificate still works is the IdP's decision. */
  private static void warnIfNotValidNow(final X509Certificate leaf, final String path) {
    try {
      leaf.checkValidity();
    } catch (CertificateException e) {
      log.warn(
          "The OIDC certificate in {} is not valid now (valid from {} to {}); the identity provider"
              + " may refuse it",
          path,
          leaf.getNotBefore(),
          leaf.getNotAfter());
    }
  }
}
