package auth.cookie

import javax.inject.Inject
import play.api.http.{FlashConfiguration, SecretConfiguration}
import play.api.libs.crypto.CookieSigner
import play.api.mvc.DefaultFlashCookieBaker

import scala.collection.immutable.Map

/**
 * Drops flash cookies whose JWT payload is compressed, before the JWT library inflates them.
 * Legacy URL encoded flash cookies (which contain '=') do not use the JWT decoder and are passed on.
 */
class CustomFlashCookieBaker @Inject() (
  override val config: FlashConfiguration,
  override val secretConfiguration: SecretConfiguration,
  cookieSigner: CookieSigner
) extends DefaultFlashCookieBaker(config, secretConfiguration, cookieSigner) {

  override def decode(encodedData: String): Map[String, String] =
    if (usesJwtCodec(encodedData) && CompressedJwtGuard.shouldReject(encodedData)) Map.empty
    else super.decode(encodedData)

  // Same routing as Play's FallbackCookieDataCodec.decode
  private def usesJwtCodec(encodedData: String): Boolean =
    !encodedData.contains('=') && encodedData.contains('.')
}
