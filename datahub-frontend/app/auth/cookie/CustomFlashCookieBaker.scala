package auth.cookie

import javax.inject.Inject
import play.api.http.{FlashConfiguration, SecretConfiguration}
import play.api.libs.crypto.CookieSigner
import play.api.mvc.{DefaultFlashCookieBaker, JWTCookieDataCodec}

/**
 * Play's flash cookie baker, with a JWT decoder that drops compressed payloads before the JWT
 * library inflates them. Play's routing between the JWT and URL encoded decoders is unchanged.
 */
class CustomFlashCookieBaker @Inject() (
  override val config: FlashConfiguration,
  override val secretConfiguration: SecretConfiguration,
  cookieSigner: CookieSigner
) extends DefaultFlashCookieBaker(config, secretConfiguration, cookieSigner) {

  override val jwtCodec: JWTCookieDataCodec =
    new GuardedJwtCookieDataCodec(secretConfiguration, config.jwt)
}
