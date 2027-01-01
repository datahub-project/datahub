package com.linkedin.metadata.utils.retired;

/**
 * What has to go when a field holds a retired reference: the innermost thing that can be removed
 * without breaking the schema.
 */
public enum FieldShape {
  /** The field is part of an entity key: the record itself names the retired type. */
  KEY,
  /** Nothing below the aspect can be removed: the whole aspect has to go. */
  REQUIRED,
  /** An optional record field can be removed. */
  OPTIONAL,
  /** An array element or map entry can be removed. */
  LIST
}
