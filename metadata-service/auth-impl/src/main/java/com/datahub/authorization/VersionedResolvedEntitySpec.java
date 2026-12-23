package com.datahub.authorization;

import com.linkedin.common.urn.Urn;
import java.util.Map;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;

/**
 * A resolved spec for a version snapshot, snapshot column copy or version set. It carries the HEAD
 * the spec was resolved against so that later steps (owner policies) reuse it instead of looking it
 * up again. A null {@code versionHead} means HEAD could not be determined and the spec is denied.
 */
@Getter
public class VersionedResolvedEntitySpec extends ResolvedEntitySpec {
  @Nullable private final Urn versionHead;

  public VersionedResolvedEntitySpec(
      @Nonnull EntitySpec spec,
      @Nonnull Map<EntityFieldType, FieldResolver> fieldResolvers,
      @Nullable Urn versionHead) {
    super(spec, fieldResolvers);
    this.versionHead = versionHead;
  }

  public boolean isUnresolvable() {
    return versionHead == null;
  }
}
