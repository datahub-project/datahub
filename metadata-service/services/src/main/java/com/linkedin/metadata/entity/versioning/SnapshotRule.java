package com.linkedin.metadata.entity.versioning;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;

import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The effective snapshot rules of one entity type, implicit aspects included. Produced by {@link
 * VersionSnapshotRules}.
 *
 * @param urnKeyField key-aspect field that gets {@code ~<label>} appended to name a snapshot
 * @param excludedAspects aspects not copied to a snapshot
 * @param columnExcludedAspects schemaField aspects not copied to the column copies; null when the
 *     type's snapshots copy no columns
 * @param writableAspects aspects a non-system caller may still write to an existing snapshot
 * @param includedRelationships relationships a snapshot keeps in the graph when they point at
 *     another snapshot; VersionOf is always kept and is not listed
 */
public record SnapshotRule(
    @Nonnull String urnKeyField,
    @Nonnull Set<String> excludedAspects,
    @Nullable Set<String> columnExcludedAspects,
    @Nonnull Set<String> writableAspects,
    @Nonnull Set<String> includedRelationships) {

  public SnapshotRule {
    excludedAspects = Set.copyOf(excludedAspects);
    columnExcludedAspects =
        columnExcludedAspects == null ? null : Set.copyOf(columnExcludedAspects);
    writableAspects = Set.copyOf(writableAspects);
    includedRelationships = Set.copyOf(includedRelationships);
  }

  /** Always writable on a snapshot, so it can be soft-deleted, whatever the policy says. */
  public static final Set<String> IMPLICIT_WRITABLE_ASPECTS = Set.of(STATUS_ASPECT_NAME);

  /** True when snapshots of this type also copy the schemaField entities of their columns. */
  public boolean copiesColumns() {
    return columnExcludedAspects != null;
  }
}
