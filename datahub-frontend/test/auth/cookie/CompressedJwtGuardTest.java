package auth.cookie;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import io.jsonwebtoken.CompressionCodecs;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import play.api.http.FlashConfiguration;
import play.api.http.SecretConfiguration;
import play.api.http.SessionConfiguration;
import play.api.libs.crypto.DefaultCookieSigner;
import play.api.mvc.DefaultFlashCookieBaker;
import play.api.mvc.DefaultJWTCookieDataCodec;
import play.api.mvc.DefaultSessionCookieBaker;
import play.api.mvc.FlashCookieBaker;
import play.api.mvc.SessionCookieBaker;
import scala.Option;
import scala.collection.immutable.Map;

public class CompressedJwtGuardTest {
  private static final String SECRET = "0123456789abcdef0123456789abcdef0123456789abcdef";
  private static final SecretConfiguration SECRET_CONFIG =
      new SecretConfiguration(SECRET, Option.empty());

  private static String b64(String json) {
    return Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(json.getBytes(StandardCharsets.UTF_8));
  }

  /** A JWT signed with the application secret whose payload is DEFLATE-compressed. */
  private static String signedCompressedJwt() {
    return Jwts.builder()
        .claim("data", java.util.Map.of("user", "alice"))
        .compressWith(CompressionCodecs.DEFLATE)
        .signWith(
            new SecretKeySpec(SECRET.getBytes(StandardCharsets.UTF_8), "HmacSHA256"),
            SignatureAlgorithm.HS256)
        .compact();
  }

  private static CustomSessionCookieBaker sessionBaker() {
    return new CustomSessionCookieBaker(
        new DefaultSessionCookieBaker().config(),
        SECRET_CONFIG,
        new DefaultCookieSigner(SECRET_CONFIG));
  }

  private static CustomFlashCookieBaker flashBaker() {
    return new CustomFlashCookieBaker(
        new DefaultFlashCookieBaker().config(),
        SECRET_CONFIG,
        new DefaultCookieSigner(SECRET_CONFIG));
  }

  private static Map<String, String> data() {
    Map<String, String> empty = scala.collection.immutable.Map$.MODULE$.empty();
    return empty.updated("user", "alice");
  }

  @Test
  public void acceptsPlainHeader() {
    assertFalse(CompressedJwtGuard.shouldReject(b64("{\"alg\":\"HS256\"}") + ".e30.sig"));
  }

  @Test
  public void rejectsZipHeader() {
    assertTrue(
        CompressedJwtGuard.shouldReject(b64("{\"alg\":\"HS256\",\"zip\":\"DEF\"}") + ".e30.sig"));
  }

  @Test
  public void rejectsLegacyCalgHeader() {
    assertTrue(
        CompressedJwtGuard.shouldReject(b64("{\"alg\":\"HS256\",\"calg\":\"DEF\"}") + ".e30.sig"));
  }

  @Test
  public void rejectsMalformedTokens() {
    assertTrue(CompressedJwtGuard.shouldReject(null));
    assertTrue(CompressedJwtGuard.shouldReject(""));
    assertTrue(CompressedJwtGuard.shouldReject("no-dot-here"));
    assertTrue(CompressedJwtGuard.shouldReject(".e30.sig"));
    assertTrue(CompressedJwtGuard.shouldReject("!!!.e30.sig"));
    assertTrue(CompressedJwtGuard.shouldReject(b64("[1,2]") + ".e30.sig"));
    assertTrue(CompressedJwtGuard.shouldReject("a".repeat(2000) + ".e30.sig"));
  }

  @Test
  public void rejectsHeaderOverLengthCap() {
    // Valid JSON with no compression field, so only the length cap rejects it.
    assertTrue(
        CompressedJwtGuard.shouldReject(
            b64("{\"alg\":\"HS256\",\"x\":\"" + "a".repeat(1000) + "\"}") + ".e30.sig"));
  }

  @Test
  public void sessionBakerRoundTripStillWorks() {
    CustomSessionCookieBaker baker = sessionBaker();
    assertEquals(data(), baker.decode(baker.encode(data())));
  }

  @Test
  public void sessionBakerDropsCompressedJwt() {
    CustomSessionCookieBaker baker = sessionBaker();
    String token = signedCompressedJwt();
    // Control: Play's own JWT decoder accepts this validly signed, compressed token.
    assertEquals(
        data(), DefaultJWTCookieDataCodec.apply(SECRET_CONFIG, baker.config().jwt()).decode(token));
    assertTrue(baker.decode(token).isEmpty());
    assertTrue(baker.jwtCodec().decode(token).isEmpty());
  }

  @Test
  public void flashBakerRoundTripStillWorks() {
    CustomFlashCookieBaker baker = flashBaker();
    assertEquals(data(), baker.decode(baker.encode(data())));
  }

  @Test
  public void flashBakerDropsCompressedJwt() {
    CustomFlashCookieBaker baker = flashBaker();
    String token = signedCompressedJwt();
    assertEquals(
        data(), DefaultJWTCookieDataCodec.apply(SECRET_CONFIG, baker.config().jwt()).decode(token));
    assertTrue(baker.decode(token).isEmpty());
    assertTrue(baker.jwtCodec().decode(token).isEmpty());
  }

  @Test
  public void bakersUseGuardedJwtCodec() {
    // The guard sits in the JWT decoder itself, so it runs for every value Play sends there.
    assertInstanceOf(GuardedJwtCookieDataCodec.class, sessionBaker().jwtCodec());
    assertInstanceOf(GuardedJwtCookieDataCodec.class, flashBaker().jwtCodec());
  }

  @Test
  public void flashBakerPassesLegacyUrlEncodedValuesThrough() {
    // Values with '=' go to Play's URL encoded codec, not the JWT codec, so the guard must not
    // drop them.
    assertEquals(data(), flashBaker().decode("user=alice"));
  }

  @Test
  public void cookiesModuleBindsGuardedBakers() {
    Injector injector =
        Guice.createInjector(
            new CustomCookiesModule(),
            new AbstractModule() {
              @Override
              protected void configure() {
                bind(SecretConfiguration.class).toInstance(SECRET_CONFIG);
                bind(SessionConfiguration.class)
                    .toInstance(new DefaultSessionCookieBaker().config());
                bind(FlashConfiguration.class).toInstance(new DefaultFlashCookieBaker().config());
              }
            });
    assertInstanceOf(
        CustomSessionCookieBaker.class, injector.getInstance(SessionCookieBaker.class));
    assertInstanceOf(CustomFlashCookieBaker.class, injector.getInstance(FlashCookieBaker.class));
  }
}
