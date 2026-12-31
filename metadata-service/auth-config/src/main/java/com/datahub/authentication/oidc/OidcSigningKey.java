package com.datahub.authentication.oidc;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.AlgorithmParameters;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.RSAPrivateKey;
import java.security.spec.ECFieldFp;
import java.security.spec.ECGenParameterSpec;
import java.security.spec.ECParameterSpec;
import java.security.spec.ECPoint;
import java.security.spec.ECPrivateKeySpec;
import java.security.spec.ECPublicKeySpec;
import java.security.spec.EllipticCurve;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.RSAPrivateCrtKeySpec;
import java.security.spec.RSAPrivateKeySpec;
import java.security.spec.RSAPublicKeySpec;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The private key DataHub signs its OIDC {@code private_key_jwt} client assertion with, parsed from
 * what an admin pastes or configures: a PKCS#8 PEM, a private JWK, or a JWK set holding one key.
 *
 * <p>GMS uses this to check a key when it is saved, and the frontend uses it to load the key at
 * sign-in, so a key that saves always loads. It accepts only what the frontend can sign with: RSA
 * keys of at least 2048 bits, and EC keys on P-256, P-384 or P-521 with the algorithm their curve
 * requires.
 *
 * @param privateKey the signing key
 * @param keyId the JWK's {@code kid}, if the key was a JWK that has one
 * @param algorithm the JWS algorithm name, for example {@code RS256} or {@code ES384}
 */
public record OidcSigningKey(
    @Nonnull PrivateKey privateKey, @Nullable String keyId, @Nonnull String algorithm) {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final int MIN_RSA_BITS = 2048;
  private static final List<String> RSA_ALGORITHMS =
      List.of("RS256", "RS384", "RS512", "PS256", "PS384", "PS512");
  private static final List<String> RSA_CRT_MEMBERS = List.of("p", "q", "dp", "dq", "qi");

  private record Curve(String jdkName, String algorithm) {}

  private static final Map<String, Curve> CURVES_BY_JWK_NAME =
      Map.of(
          "P-256", new Curve("secp256r1", "ES256"),
          "P-384", new Curve("secp384r1", "ES384"),
          "P-521", new Curve("secp521r1", "ES512"));
  private static final Map<Integer, String> EC_ALGORITHM_BY_FIELD_SIZE =
      Map.of(256, "ES256", 384, "ES384", 521, "ES512");

  /**
   * Parses a key and picks its algorithm. The configured algorithm wins over a JWK's own {@code
   * alg}; with neither, RSA keys use RS256 and EC keys the algorithm their curve requires.
   *
   * @throws IllegalArgumentException when the key can't be parsed or can't be used for signing, or
   *     the algorithm doesn't fit it. Messages never include key material.
   */
  @Nonnull
  public static OidcSigningKey parse(
      @Nonnull final String value, @Nullable final String configuredAlgorithm) {
    final String trimmed = value.trim();
    if (trimmed.startsWith("{")) {
      return fromJwk(trimmed, configuredAlgorithm);
    }
    final PrivateKey key = parsePkcs8(trimmed);
    return new OidcSigningKey(key, null, resolveAlgorithm(key, configuredAlgorithm));
  }

  private static OidcSigningKey fromJwk(
      @Nonnull final String json, @Nullable final String configuredAlgorithm) {
    JsonNode jwk;
    try {
      jwk = MAPPER.readTree(json);
    } catch (JsonProcessingException e) {
      // Jackson's message quotes the input, which here is a private key.
      throw new IllegalArgumentException("The private key is not valid JSON");
    }
    if (jwk.has("keys")) {
      if (!jwk.get("keys").isArray() || jwk.get("keys").size() != 1) {
        throw new IllegalArgumentException("The JWK set must hold exactly one key");
      }
      jwk = jwk.get("keys").get(0);
    }
    if (!jwk.hasNonNull("d")) {
      throw new IllegalArgumentException(
          "The JWK is a public key; paste the private key (it has a \"d\" member)");
    }
    final String keyType = jwk.path("kty").asText();
    final PrivateKey key =
        switch (keyType) {
          case "RSA" -> rsaFromJwk(jwk);
          case "EC" -> ecFromJwk(jwk);
          default ->
              throw new IllegalArgumentException(
                  "The JWK must be an RSA or EC key, not \"" + keyType + "\"");
        };
    if (!isKeyPair(key, publicKeyFromJwk(jwk, key))) {
      // Otherwise the key would be registered with an IdP under the wrong public key.
      throw new IllegalArgumentException(
          "The JWK's private key (d) does not match its public key members");
    }
    final String jwkAlgorithm = jwk.hasNonNull("alg") ? jwk.get("alg").asText() : null;
    return new OidcSigningKey(
        key,
        jwk.hasNonNull("kid") ? jwk.get("kid").asText() : null,
        resolveAlgorithm(key, configuredAlgorithm != null ? configuredAlgorithm : jwkAlgorithm));
  }

  /** The JWK's public half: n and e for RSA, x and y on the private key's curve for EC. */
  private static PublicKey publicKeyFromJwk(
      @Nonnull final JsonNode jwk, @Nonnull final PrivateKey privateKey) {
    try {
      if (privateKey instanceof ECPrivateKey ec) {
        return KeyFactory.getInstance("EC")
            .generatePublic(
                new ECPublicKeySpec(
                    new ECPoint(jwkInteger(jwk, "x"), jwkInteger(jwk, "y")), ec.getParams()));
      }
      return KeyFactory.getInstance("RSA")
          .generatePublic(new RSAPublicKeySpec(jwkInteger(jwk, "n"), jwkInteger(jwk, "e")));
    } catch (GeneralSecurityException e) {
      throw new IllegalArgumentException("The JWK's public members are not a valid public key");
    }
  }

  /** True when the public key, for example a certificate's, belongs to this private key. */
  public boolean matches(@Nonnull final PublicKey publicKey) {
    return isKeyPair(privateKey, publicKey);
  }

  /** Signs a fixed message with the private half and verifies it with the public half. */
  private static boolean isKeyPair(
      @Nonnull final PrivateKey privateKey, @Nonnull final PublicKey publicKey) {
    final String algorithm =
        privateKey instanceof ECPrivateKey ? "SHA256withECDSA" : "SHA256withRSA";
    final byte[] message = "datahub-oidc-key-pair-check".getBytes(StandardCharsets.UTF_8);
    try {
      final Signature signer = Signature.getInstance(algorithm);
      signer.initSign(privateKey);
      signer.update(message);
      final byte[] signature = signer.sign();
      final Signature verifier = Signature.getInstance(algorithm);
      verifier.initVerify(publicKey);
      verifier.update(message);
      return verifier.verify(signature);
    } catch (GeneralSecurityException e) {
      return false;
    }
  }

  private static PrivateKey rsaFromJwk(@Nonnull final JsonNode jwk) {
    final BigInteger modulus = jwkInteger(jwk, "n");
    final BigInteger publicExponent = jwkInteger(jwk, "e");
    final BigInteger privateExponent = jwkInteger(jwk, "d");
    final long crtMembers = RSA_CRT_MEMBERS.stream().filter(jwk::hasNonNull).count();
    if (crtMembers != 0 && crtMembers != RSA_CRT_MEMBERS.size()) {
      throw new IllegalArgumentException(
          "The RSA JWK must have all of p, q, dp, dq and qi, or none of them");
    }
    try {
      return KeyFactory.getInstance("RSA")
          .generatePrivate(
              crtMembers == 0
                  ? new RSAPrivateKeySpec(modulus, privateExponent)
                  : new RSAPrivateCrtKeySpec(
                      modulus,
                      publicExponent,
                      privateExponent,
                      jwkInteger(jwk, "p"),
                      jwkInteger(jwk, "q"),
                      jwkInteger(jwk, "dp"),
                      jwkInteger(jwk, "dq"),
                      jwkInteger(jwk, "qi")));
    } catch (GeneralSecurityException e) {
      throw new IllegalArgumentException("The JWK is not a valid RSA private key");
    }
  }

  private static PrivateKey ecFromJwk(@Nonnull final JsonNode jwk) {
    final String curveName = jwk.path("crv").asText();
    final Curve curve = CURVES_BY_JWK_NAME.get(curveName);
    if (curve == null) {
      throw new IllegalArgumentException(
          "Unsupported EC curve \"" + curveName + "\"; use P-256, P-384 or P-521");
    }
    final BigInteger x = jwkInteger(jwk, "x");
    final BigInteger y = jwkInteger(jwk, "y");
    final BigInteger d = jwkInteger(jwk, "d");
    try {
      final AlgorithmParameters parameters = AlgorithmParameters.getInstance("EC");
      parameters.init(new ECGenParameterSpec(curve.jdkName()));
      final ECParameterSpec spec = parameters.getParameterSpec(ECParameterSpec.class);
      if (!isOnCurve(spec.getCurve(), x, y)) {
        throw new IllegalArgumentException(
            "The EC JWK's x and y coordinates are not on the " + curveName + " curve");
      }
      return KeyFactory.getInstance("EC").generatePrivate(new ECPrivateKeySpec(d, spec));
    } catch (GeneralSecurityException e) {
      throw new IllegalArgumentException("The JWK is not a valid EC private key");
    }
  }

  /** y^2 = x^3 + ax + b (mod p), the check JWK libraries apply to an EC public point. */
  private static boolean isOnCurve(
      @Nonnull final EllipticCurve curve,
      @Nonnull final BigInteger x,
      @Nonnull final BigInteger y) {
    final BigInteger p = ((ECFieldFp) curve.getField()).getP();
    final BigInteger left = y.multiply(y).mod(p);
    final BigInteger right = x.pow(3).add(curve.getA().multiply(x)).add(curve.getB()).mod(p);
    return left.equals(right);
  }

  private static BigInteger jwkInteger(@Nonnull final JsonNode jwk, @Nonnull final String member) {
    if (!jwk.hasNonNull(member)) {
      throw new IllegalArgumentException("The JWK is missing \"" + member + "\"");
    }
    try {
      return new BigInteger(1, Base64.getUrlDecoder().decode(jwk.get(member).asText()));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("The JWK member \"" + member + "\" is not base64url");
    }
  }

  private static PrivateKey parsePkcs8(@Nonnull final String pem) {
    if (pem.contains("BEGIN ENCRYPTED PRIVATE KEY")) {
      throw new IllegalArgumentException(
          "Encrypted private keys are not supported. Decrypt it with: openssl pkcs8 -topk8"
              + " -nocrypt -in key.pem -out key-pkcs8.pem");
    }
    if (pem.contains("BEGIN RSA PRIVATE KEY") || pem.contains("BEGIN EC PRIVATE KEY")) {
      throw new IllegalArgumentException(
          "The private key must be PKCS#8 (BEGIN PRIVATE KEY) or a JWK. Convert it with: openssl"
              + " pkcs8 -topk8 -nocrypt -in key.pem -out key-pkcs8.pem");
    }
    // Helm values and env files often carry the PEM on one line with literal "\n" separators.
    final String base64 =
        pem.replace("-----BEGIN PRIVATE KEY-----", "")
            .replace("-----END PRIVATE KEY-----", "")
            .replace("\\n", "")
            .replaceAll("\\s", "");
    final byte[] der;
    try {
      der = Base64.getDecoder().decode(base64);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("The private key is not valid PEM");
    }
    for (final String keyType : List.of("RSA", "EC")) {
      try {
        return KeyFactory.getInstance(keyType).generatePrivate(new PKCS8EncodedKeySpec(der));
      } catch (GeneralSecurityException ignored) {
        // Try the next key type.
      }
    }
    throw new IllegalArgumentException("The private key is not a PKCS#8 RSA or EC private key");
  }

  private static String resolveAlgorithm(
      @Nonnull final PrivateKey key, @Nullable final String configured) {
    final String requested =
        configured == null || configured.isBlank() ? null : configured.trim().toUpperCase();
    if (key instanceof RSAPrivateKey rsa) {
      if (rsa.getModulus().bitLength() < MIN_RSA_BITS) {
        throw new IllegalArgumentException(
            "The RSA key must be at least " + MIN_RSA_BITS + " bits");
      }
      if (requested == null) {
        return "RS256";
      }
      if (!RSA_ALGORITHMS.contains(requested)) {
        throw new IllegalArgumentException(
            "Algorithm " + requested + " does not fit an RSA key; use one of " + RSA_ALGORITHMS);
      }
      return requested;
    }
    if (key instanceof ECPrivateKey ec) {
      // The JDK builds a key from any scalar, but only 1..n-1 (n = the curve order) can sign;
      // anything else, zero included, fails at sign-in.
      final BigInteger scalar = ec.getS();
      if (scalar.signum() <= 0 || scalar.compareTo(ec.getParams().getOrder()) >= 0) {
        throw new IllegalArgumentException(
            "The EC private key is out of range for its curve (it must be between 1 and the"
                + " curve order minus 1)");
      }
      final int fieldSize = ec.getParams().getCurve().getField().getFieldSize();
      final String required = EC_ALGORITHM_BY_FIELD_SIZE.get(fieldSize);
      if (required == null) {
        throw new IllegalArgumentException(
            "Unsupported EC curve of " + fieldSize + " bits; use P-256, P-384 or P-521");
      }
      if (requested != null && !requested.equals(required)) {
        throw new IllegalArgumentException(
            "Algorithm " + requested + " does not fit this EC key's curve; it needs " + required);
      }
      return required;
    }
    throw new IllegalArgumentException("Unsupported key type " + key.getAlgorithm());
  }
}
