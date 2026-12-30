package auth.cookie;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Rejects cookie JWTs whose header asks for a compressed payload.
 *
 * <p>Play encodes session and flash cookies as JWTs and never compresses them. The JWT library that
 * Play uses inflates a compressed payload before it checks the signature, so an unsigned cookie
 * with a compression header makes the server inflate attacker-supplied data. This check runs before
 * Play's decoder and stops such cookies without inflating them.
 */
public final class CompressedJwtGuard {
  private static final Logger log = LoggerFactory.getLogger(CompressedJwtGuard.class);
  // A Play cookie header is about 20 characters. Anything much longer is not one of ours.
  private static final int MAX_HEADER_LENGTH = 1024;
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private CompressedJwtGuard() {}

  /**
   * Returns true if the JWT header is missing, cannot be parsed, or names a compression algorithm
   * ("zip", or the older "calg" field).
   */
  public static boolean shouldReject(String encodedJwt) {
    if (encodedJwt == null) {
      return true;
    }
    int dot = encodedJwt.indexOf('.');
    if (dot <= 0 || dot > MAX_HEADER_LENGTH) {
      log.debug("Dropping cookie JWT: header is missing or too long");
      return true;
    }
    try {
      byte[] headerBytes = Base64.getUrlDecoder().decode(encodedJwt.substring(0, dot));
      JsonNode header = MAPPER.readTree(new String(headerBytes, StandardCharsets.UTF_8));
      if (header == null || !header.isObject()) {
        log.debug("Dropping cookie JWT: header is not a JSON object");
        return true;
      }
      if (header.has("zip") || header.has("calg")) {
        log.warn("Dropping cookie JWT with a compression header");
        return true;
      }
      return false;
    } catch (Exception e) {
      log.debug("Dropping cookie JWT: header cannot be parsed", e);
      return true;
    }
  }
}
