package com.linkedin.metadata.utils.retired;

/** What an aspect field holds that can name an entity type. */
public enum ReferenceKind {
  /** A urn, whose entity type is the type it names. */
  URN,
  /** An entity type name, such as {@code dataset}. */
  TYPE_NAME
}
