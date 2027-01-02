package com.linkedin.metadata.search.elasticsearch.retired;

import java.util.Objects;
import javax.annotation.Nonnull;

/** A change to make to the documents of a target, by one or more by-query tasks. */
public record ByQueryJob(@Nonnull DeleteByQueryTarget target, @Nonnull ByQueryChange change) {

  public ByQueryJob {
    Objects.requireNonNull(target, "target");
    Objects.requireNonNull(change, "change");
  }
}
