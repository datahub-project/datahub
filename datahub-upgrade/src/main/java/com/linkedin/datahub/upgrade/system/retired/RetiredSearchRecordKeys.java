package com.linkedin.datahub.upgrade.system.retired;

/**
 * The stores of the search handlers, as their {@link RetiredRecordKeys} name them: counts under
 * {@code count.<store>.<outcome>}, details under {@code <store>.<name>}.
 */
public final class RetiredSearchRecordKeys {

  public static final String SEARCH_DOCUMENTS = "searchDocuments";
  public static final String GRAPH_EDGES = "graphEdges";
  public static final String GRAPH_VIA = "graphVia";

  /** Graph nodes, which only Neo4j stores. */
  public static final String GRAPH_NODES = "graphNodes";

  public static final String SYSTEM_METADATA = "systemMetadata";
  public static final String INDICES = "indices";

  static final String ASPECT_SKIP_REASON =
      "aspect tombstone: only a retired entity type's data is deleted here";

  private RetiredSearchRecordKeys() {}
}
