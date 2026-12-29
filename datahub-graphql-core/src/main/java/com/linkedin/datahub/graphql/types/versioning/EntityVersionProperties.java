package com.linkedin.datahub.graphql.types.versioning;

import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.generated.VersionProperties;
import javax.annotation.Nonnull;
import lombok.Getter;

/**
 * {@link VersionProperties} that remember which entity they belong to, so field resolvers such as
 * {@code isHead} can compare that entity with its version set. The URN is not part of the schema.
 */
@Getter
public class EntityVersionProperties extends VersionProperties {

  @Nonnull private final Urn entityUrn;

  public EntityVersionProperties(@Nonnull final Urn entityUrn) {
    this.entityUrn = entityUrn;
  }
}
