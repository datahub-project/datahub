package auth.cookie

import play.api.http.{JWTConfiguration, SecretConfiguration}
import play.api.mvc.DefaultJWTCookieDataCodec

import scala.collection.immutable.Map

/**
 * Play's JWT cookie codec, with one extra check: a token whose header asks for a compressed
 * payload is dropped before the JWT library inflates it. The cookie bakers use this codec as
 * their jwtCodec, so the check runs whichever way Play routes a cookie value to the JWT decoder.
 */
class GuardedJwtCookieDataCodec(
  secretConfiguration: SecretConfiguration,
  jwtConfiguration: JWTConfiguration
) extends DefaultJWTCookieDataCodec(secretConfiguration, jwtConfiguration) {

  override def decode(encodedString: String): Map[String, String] =
    if (CompressedJwtGuard.shouldReject(encodedString)) Map.empty
    else super.decode(encodedString)
}
