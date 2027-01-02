package com.linkedin.metadata.search.elasticsearch.retired;

import java.util.Objects;
import javax.annotation.Nonnull;
import org.opensearch.script.Script;

/**
 * What a by-query task does to each document its query matches: delete it, or update it in place
 * with a script. An update keeps the document's id and routing.
 */
public sealed interface ByQueryChange permits ByQueryChange.Delete, ByQueryChange.Update {

  ByQueryChange DELETE = new Delete();

  @Nonnull
  static ByQueryChange update(@Nonnull final Script script) {
    return new Update(script);
  }

  /** The task's name in logs and errors. */
  @Nonnull
  String action();

  /** Deletes each document, by delete-by-query. */
  record Delete() implements ByQueryChange {

    @Nonnull
    @Override
    public String action() {
      return "delete-by-query";
    }
  }

  /** Runs {@code script} on each document, by update-by-query. */
  record Update(@Nonnull Script script) implements ByQueryChange {

    public Update {
      Objects.requireNonNull(script, "script");
    }

    @Nonnull
    @Override
    public String action() {
      return "update-by-query";
    }
  }
}
