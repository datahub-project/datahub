package com.linkedin.datahub.upgrade.system.retired;

import java.util.Collection;
import javax.annotation.Nonnull;

/**
 * The stores of the search handlers, as their {@link RetiredRecordKeys} name them: counts under
 * {@code count.<store>.<outcome>}, details under {@code <store>.<name>}.
 */
public final class RetiredSearchRecordKeys {

  public static final String SEARCH_DOCUMENTS = "searchDocuments";
  public static final String SEARCH_FIELDS = "searchFields";
  public static final String GRAPH_EDGES = "graphEdges";
  public static final String GRAPH_VIA = "graphVia";

  /** Graph nodes, which only Neo4j stores. */
  public static final String GRAPH_NODES = "graphNodes";

  public static final String SYSTEM_METADATA = "systemMetadata";
  public static final String INDICES = "indices";

  private RetiredSearchRecordKeys() {}

  /** {@code values} joined with commas, or {@code none} when there are none, as a record value. */
  @Nonnull
  static String joinOrNone(@Nonnull final Collection<String> values) {
    return values.isEmpty() ? "none" : String.join(",", values);
  }
}
