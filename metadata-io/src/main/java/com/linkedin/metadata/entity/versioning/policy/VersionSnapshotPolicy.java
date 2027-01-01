package com.linkedin.metadata.entity.versioning.policy;

import static com.linkedin.metadata.Constants.SNAPSHOT_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;

import com.linkedin.metadata.entity.versioning.SnapshotRule;
import com.linkedin.versionset.EntitySnapshotPolicy;
import java.util.HashSet;
import java.util.Set;
import javax.annotation.Nonnull;

/** Turns a per-type policy into its effective rules by adding the implicit rules. */
public final class VersionSnapshotPolicy {

  /** Never copied to a snapshot: it writes its own versionProperties and starts live. */
  public static final Set<String> IMPLICIT_EXCLUDED_ASPECTS =
      Set.of(VERSION_PROPERTIES_ASPECT_NAME, STATUS_ASPECT_NAME);

  /** Never copied to a column copy: it starts live and gets fresh snapshot flags. */
  public static final Set<String> IMPLICIT_COLUMN_EXCLUDED_ASPECTS =
      Set.of(STATUS_ASPECT_NAME, SNAPSHOT_PROPERTIES_ASPECT_NAME);

  private VersionSnapshotPolicy() {}

  /**
   * Adds the implicit rules to a per-type policy.
   *
   * @param policy the policy of one entity type
   * @return the type's effective rules
   */
  @Nonnull
  public static SnapshotRule rule(@Nonnull EntitySnapshotPolicy policy) {
    final Set<String> excluded = new HashSet<>(IMPLICIT_EXCLUDED_ASPECTS);
    excluded.addAll(policy.getExcludedAspects());
    final Set<String> writable = new HashSet<>(SnapshotRule.IMPLICIT_WRITABLE_ASPECTS);
    writable.addAll(policy.getWritableAspects());
    Set<String> columnExcluded = null;
    if (policy.hasColumns()) {
      final Set<String> columns = new HashSet<>(IMPLICIT_COLUMN_EXCLUDED_ASPECTS);
      columns.addAll(policy.getColumns().getExcludedAspects());
      columnExcluded = columns;
    }
    return new SnapshotRule(
        policy.getUrnKeyField(),
        excluded,
        columnExcluded,
        writable,
        new HashSet<>(policy.getIncludedRelationships()));
  }
}
