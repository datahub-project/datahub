package com.datahub.authentication.oidc;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import java.math.BigInteger;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.interfaces.RSAPrivateCrtKey;
import java.security.spec.ECGenParameterSpec;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

public class OidcSigningKeyTest {

  private KeyPair rsa;
  private KeyPair p256;
  private KeyPair p384;
  private KeyPair p521;

  @BeforeClass
  public void generateKeys() throws Exception {
    final KeyPairGenerator rsaGenerator = KeyPairGenerator.getInstance("RSA");
    rsaGenerator.initialize(2048);
    rsa = rsaGenerator.generateKeyPair();
    p256 = ecKeyPair("secp256r1");
    p384 = ecKeyPair("secp384r1");
    p521 = ecKeyPair("secp521r1");
  }

  private static KeyPair ecKeyPair(final String curve) throws Exception {
    final KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
    generator.initialize(new ECGenParameterSpec(curve));
    return generator.generateKeyPair();
  }

  private static String pem(final KeyPair pair) {
    return "-----BEGIN PRIVATE KEY-----\n"
        + Base64.getMimeEncoder().encodeToString(pair.getPrivate().getEncoded())
        + "\n-----END PRIVATE KEY-----\n";
  }

  private static String b64(final BigInteger value) {
    final byte[] bytes = value.toByteArray();
    final int start = bytes.length > 1 && bytes[0] == 0 ? 1 : 0;
    return Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(Arrays.copyOfRange(bytes, start, bytes.length));
  }

  private static String json(final Map<String, String> members) {
    return members.entrySet().stream()
        .map(e -> "\"" + e.getKey() + "\":\"" + e.getValue() + "\"")
        .collect(Collectors.joining(",", "{", "}"));
  }

  private Map<String, String> rsaJwk() {
    final RSAPrivateCrtKey key = (RSAPrivateCrtKey) rsa.getPrivate();
    final Map<String, String> jwk = new LinkedHashMap<>();
    jwk.put("kty", "RSA");
    jwk.put("kid", "rsa-1");
    jwk.put("n", b64(key.getModulus()));
    jwk.put("e", b64(key.getPublicExponent()));
    jwk.put("d", b64(key.getPrivateExponent()));
    jwk.put("p", b64(key.getPrimeP()));
    jwk.put("q", b64(key.getPrimeQ()));
    jwk.put("dp", b64(key.getPrimeExponentP()));
    jwk.put("dq", b64(key.getPrimeExponentQ()));
    jwk.put("qi", b64(key.getCrtCoefficient()));
    return jwk;
  }

  private static Map<String, String> ecJwk(final KeyPair pair, final String curve) {
    final ECPublicKey publicKey = (ECPublicKey) pair.getPublic();
    final Map<String, String> jwk = new LinkedHashMap<>();
    jwk.put("kty", "EC");
    jwk.put("crv", curve);
    jwk.put("x", b64(publicKey.getW().getAffineX()));
    jwk.put("y", b64(publicKey.getW().getAffineY()));
    jwk.put("d", b64(((ECPrivateKey) pair.getPrivate()).getS()));
    return jwk;
  }

  @Test
  public void pemKeysGetTheAlgorithmTheirTypeAndCurveNeed() {
    final OidcSigningKey rsaKey = OidcSigningKey.parse(pem(rsa), null);
    assertEquals(rsaKey.algorithm(), "RS256");
    assertNull(rsaKey.keyId());
    assertEquals(OidcSigningKey.parse(pem(p256), null).algorithm(), "ES256");
    assertEquals(OidcSigningKey.parse(pem(p384), null).algorithm(), "ES384");
    assertEquals(OidcSigningKey.parse(pem(p521), null).algorithm(), "ES512");
    assertEquals(OidcSigningKey.parse(pem(rsa), "ps384").algorithm(), "PS384");
    // Env files and Helm values often carry the PEM on one line with literal "\n".
    assertEquals(OidcSigningKey.parse(pem(rsa).replace("\n", "\\n"), null).algorithm(), "RS256");
  }

  @Test
  public void algorithmThatDoesNotFitTheKeyIsRejected() {
    assertThrows(IllegalArgumentException.class, () -> OidcSigningKey.parse(pem(p384), "ES256"));
    assertThrows(IllegalArgumentException.class, () -> OidcSigningKey.parse(pem(rsa), "ES256"));
    assertThrows(IllegalArgumentException.class, () -> OidcSigningKey.parse(pem(p256), "RS256"));
  }

  @Test
  public void privateJwksAreReadWithTheirKidAndAlg() {
    final Map<String, String> jwk = rsaJwk();
    jwk.put("alg", "RS384");
    final OidcSigningKey key = OidcSigningKey.parse(json(jwk), null);
    assertEquals(key.keyId(), "rsa-1");
    assertEquals(key.algorithm(), "RS384");
    // A configured algorithm wins over the JWK's own.
    assertEquals(OidcSigningKey.parse(json(jwk), "PS256").algorithm(), "PS256");
    // A JWK set holding one key, and an RSA JWK without the CRT members.
    assertEquals(OidcSigningKey.parse("{\"keys\":[" + json(jwk) + "]}", null).keyId(), "rsa-1");
    final Map<String, String> minimal = rsaJwk();
    minimal.keySet().removeAll(java.util.List.of("p", "q", "dp", "dq", "qi"));
    assertEquals(OidcSigningKey.parse(json(minimal), null).algorithm(), "RS256");

    assertEquals(OidcSigningKey.parse(json(ecJwk(p256, "P-256")), null).algorithm(), "ES256");
    assertEquals(OidcSigningKey.parse(json(ecJwk(p384, "P-384")), null).algorithm(), "ES384");
    assertEquals(OidcSigningKey.parse(json(ecJwk(p521, "P-521")), null).algorithm(), "ES512");
  }

  @Test
  public void jwksTheFrontendCannotLoadAreRejected() {
    final Map<String, String> noExponent = rsaJwk();
    noExponent.remove("e");
    assertThrows(
        IllegalArgumentException.class, () -> OidcSigningKey.parse(json(noExponent), null));

    final Map<String, String> partialCrt = rsaJwk();
    partialCrt.remove("qi");
    assertThrows(
        IllegalArgumentException.class, () -> OidcSigningKey.parse(json(partialCrt), null));

    for (final String member : new String[] {"x", "y"}) {
      final Map<String, String> ec = ecJwk(p256, "P-256");
      ec.remove(member);
      assertThrows(IllegalArgumentException.class, () -> OidcSigningKey.parse(json(ec), null));
    }

    // A corrupted public point is not on the curve.
    final Map<String, String> offCurve = ecJwk(p256, "P-256");
    offCurve.put(
        "y", b64(((ECPublicKey) p256.getPublic()).getW().getAffineY().add(BigInteger.ONE)));
    assertThrows(IllegalArgumentException.class, () -> OidcSigningKey.parse(json(offCurve), null));

    // The JDK accepts any scalar, but only 1..n-1 can sign.
    final java.security.spec.ECParameterSpec p256Params =
        ((ECPrivateKey) p256.getPrivate()).getParams();
    for (final BigInteger scalar :
        new BigInteger[] {
          BigInteger.ZERO, p256Params.getOrder(), p256Params.getOrder().add(BigInteger.ONE)
        }) {
      final Map<String, String> outOfRange = ecJwk(p256, "P-256");
      outOfRange.put("d", scalar.signum() == 0 ? "AA" : b64(scalar));
      assertThrows(
          IllegalArgumentException.class, () -> OidcSigningKey.parse(json(outOfRange), null));
    }

    final Map<String, String> wrongCurve = ecJwk(p384, "P-256");
    assertThrows(
        IllegalArgumentException.class, () -> OidcSigningKey.parse(json(wrongCurve), null));

    final Map<String, String> publicOnly = rsaJwk();
    publicOnly.keySet().removeAll(java.util.List.of("d", "p", "q", "dp", "dq", "qi"));
    assertThrows(
        IllegalArgumentException.class, () -> OidcSigningKey.parse(json(publicOnly), null));

    assertThrows(
        IllegalArgumentException.class,
        () ->
            OidcSigningKey.parse(
                "{\"keys\":[" + json(rsaJwk()) + "," + json(rsaJwk()) + "]}", null));
  }

  @Test
  public void jwkWhosePrivateAndPublicPartsDoNotMatchIsRejected() throws Exception {
    final KeyPairGenerator rsaGenerator = KeyPairGenerator.getInstance("RSA");
    rsaGenerator.initialize(2048);
    final RSAPrivateCrtKey other = (RSAPrivateCrtKey) rsaGenerator.generateKeyPair().getPrivate();
    final Map<String, String> rsaMismatch = rsaJwk();
    rsaMismatch.keySet().removeAll(java.util.List.of("p", "q", "dp", "dq", "qi"));
    rsaMismatch.put("d", b64(other.getPrivateExponent()));
    assertThrows(
        IllegalArgumentException.class, () -> OidcSigningKey.parse(json(rsaMismatch), null));

    // d from another P-256 key, x and y from this one.
    final Map<String, String> ecMismatch = ecJwk(p256, "P-256");
    ecMismatch.put("d", b64(((ECPrivateKey) ecKeyPair("secp256r1").getPrivate()).getS()));
    assertThrows(
        IllegalArgumentException.class, () -> OidcSigningKey.parse(json(ecMismatch), null));
  }

  @Test
  public void otherUnusableKeysAreRejected() throws Exception {
    final KeyPairGenerator small = KeyPairGenerator.getInstance("RSA");
    small.initialize(1024);
    assertThrows(
        IllegalArgumentException.class,
        () -> OidcSigningKey.parse(pem(small.generateKeyPair()), null));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            OidcSigningKey.parse(
                "-----BEGIN RSA PRIVATE KEY-----\nAAAA\n-----END RSA PRIVATE KEY-----", null));
    assertThrows(IllegalArgumentException.class, () -> OidcSigningKey.parse("not a key", null));
    final IllegalArgumentException encrypted =
        expectThrows(
            IllegalArgumentException.class,
            () ->
                OidcSigningKey.parse(
                    "-----BEGIN ENCRYPTED PRIVATE KEY-----\nAAAA\n-----END ENCRYPTED PRIVATE KEY-----",
                    null));
    assertTrue(encrypted.getMessage().contains("Encrypted"));
    // Without -topk8, openssl reads PKCS#8 instead of writing it and the command fails.
    assertTrue(encrypted.getMessage().contains("openssl pkcs8 -topk8 -nocrypt -in key.pem"));
  }

  @Test
  public void onlyTheKeysOwnPublicKeyMatches() throws Exception {
    final OidcSigningKey rsaKey = OidcSigningKey.parse(pem(rsa), null);
    assertTrue(rsaKey.matches(rsa.getPublic()));
    assertFalse(rsaKey.matches(p256.getPublic()));

    final OidcSigningKey ecKey = OidcSigningKey.parse(pem(p256), null);
    assertTrue(ecKey.matches(p256.getPublic()));
    assertFalse(ecKey.matches(ecKeyPair("secp256r1").getPublic()));
    assertFalse(ecKey.matches(p384.getPublic()));
  }

  @Test
  public void invalidJsonErrorDoesNotQuoteTheKey() {
    final String broken = json(rsaJwk()).replace("}", "");
    final IllegalArgumentException error =
        expectThrows(IllegalArgumentException.class, () -> OidcSigningKey.parse(broken, null));
    assertFalse(error.getMessage().contains(rsaJwk().get("d")));
  }
}
