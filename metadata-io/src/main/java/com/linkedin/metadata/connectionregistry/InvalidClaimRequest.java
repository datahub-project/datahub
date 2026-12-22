package com.linkedin.metadata.connectionregistry;

import javax.annotation.Nonnull;

/** A request about claims that is malformed or too large; the message is safe to show a client. */
public class InvalidClaimRequest extends IllegalArgumentException {
  public InvalidClaimRequest(@Nonnull String message) {
    super(message);
  }
}
