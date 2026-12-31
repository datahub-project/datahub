package auth.cookie

import javax.inject.Inject
import play.api.http.{SecretConfiguration, SessionConfiguration}
import play.api.libs.crypto.CookieSigner
import play.api.mvc.{DefaultSessionCookieBaker, JWTCookieDataCodec}

import scala.collection.immutable.Map

/**
 * Overrides default fallback to URL Encoding behavior, prevents usage of old URL encoded session cookies
 * @param config
 * @param secretConfiguration
 * @param cookieSigner
 */
class CustomSessionCookieBaker @Inject() (
  override val config: SessionConfiguration,
  override val secretConfiguration: SecretConfiguration,
  cookieSigner: CookieSigner
) extends DefaultSessionCookieBaker(config, secretConfiguration, cookieSigner) {
  // Has to be a Scala class because it extends a trait with concrete implementations, Scala does compilation tricks

  // Drops cookies with a compressed JWT payload before the JWT library inflates them.
  override val jwtCodec: JWTCookieDataCodec =
    new GuardedJwtCookieDataCodec(secretConfiguration, config.jwt)

  // Forces use of jwt encoding and disallows fallback to legacy url encoding.
  override def decode(encodedData: String): Map[String, String] = jwtCodec.decode(encodedData)
}
