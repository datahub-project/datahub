package com.datahub.authentication.token;

/**
 * A validly signed token whose actor is missing, removed or suspended. A type of its own so that
 * logs can say this was the reason without quoting any message.
 */
public class ActorNotActiveException extends TokenException {

  public ActorNotActiveException(final String message) {
    super(message);
  }
}
