package com.linkedin.metadata.utils.retired;

/** What to do with a field that holds a reference to a retired entity type. */
public enum ReferenceRule {
  /** Remove the reference, or the innermost list entry or optional field that holds it. */
  STRIP,
  /**
   * Remove the reference from its list while other entries stay. If it's the only entry, {@link
   * #SUPPORT}: an empty list there means every type or everyone.
   */
  STRIP_IF_OTHERS_REMAIN,
  /**
   * Refuse: removing the reference would change what the record means, and an admin can delete the
   * record in the UI. The row names the page ({@link ReferenceFix}).
   */
  STOP,
  /**
   * Refuse, as {@link #STOP}, for a record no UI can delete: the field is required, or the record
   * has no delete in the UI. The cleanup report lists it for support, who remove it through the
   * API.
   */
  SUPPORT,
  /** Delete the record that holds the reference. */
  DELETE_RECORD,
  /**
   * The field is required or part of a key, so the reference can only go with the referring aspect
   * or entity. {@link #SUPPORT} unless the tombstone sets {@code cascade: true}; then that aspect
   * or entity is deleted.
   */
  CASCADE,
  /** The field matches a reference name pattern but holds no entity reference. */
  NOT_A_REFERENCE,
  /**
   * Leave the reference: the field is in timeseries rows that can't be edited and that retention
   * removes. It never stops a tombstone; the report counts it as left to expire.
   */
  EXPIRE,
  /**
   * No rule is written for the field. Only the catalog returns this, never the rules file; callers
   * treat it as {@link #SUPPORT}.
   */
  UNCLASSIFIED
}
