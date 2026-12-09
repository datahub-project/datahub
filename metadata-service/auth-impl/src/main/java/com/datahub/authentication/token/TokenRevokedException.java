package com.datahub.authentication.token;

/**
 * A validly signed token that was revoked, or whose OAuth2 session was revoked. A type of its own
 * so that logs can say this was the reason without quoting any message.
 */
public class TokenRevokedException extends TokenException {

  public TokenRevokedException(final String message) {
    super(message);
  }
}
