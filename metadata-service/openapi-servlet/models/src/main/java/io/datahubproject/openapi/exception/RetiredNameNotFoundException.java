package io.datahubproject.openapi.exception;

/**
 * A read of an entity type, or an aspect of one, that the entity registry retired. It is answered
 * 404 with a message saying the name was retired. A write of one is rejected as a validation error
 * instead.
 */
public class RetiredNameNotFoundException extends RuntimeException {

  public RetiredNameNotFoundException(String message) {
    super(message);
  }
}
