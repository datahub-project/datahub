package com.datahub.authentication.token;

/**
 * A validly signed token whose actor has no corp user key aspect, even after a read from the
 * primary store. Separate from {@link ActorNotActiveException} (removed or suspended) so that logs
 * can tell a user that does not exist from one that was disabled.
 */
public class ActorNotFoundException extends ActorNotActiveException {

  public ActorNotFoundException(final String message) {
    super(message);
  }
}
