package auth.sso;

import com.fasterxml.jackson.core.JsonProcessingException;
import javax.annotation.Nonnull;

/** Describes SSO configuration errors for logs without the settings that caused them. */
public final class SsoErrors {

  private SsoErrors() {}

  /**
   * The exception's type and message, for logging in place of the settings and the stack trace. The
   * SSO settings JSON and the static config both carry the client secret and the private_key_jwt
   * key, so callers never log them, and a cause's message can quote them. Jackson quotes the start
   * of its input in its message, so its original message is used instead.
   */
  @Nonnull
  public static String describeSafely(@Nonnull final Throwable e) {
    final String message =
        e instanceof JsonProcessingException jsonError
            ? jsonError.getOriginalMessage()
            : e.getMessage();
    return e.getClass().getName() + ": " + message;
  }
}
