package com.linkedin.gms.factory.common;

public final class StructuredPropertyGraphEdges {

  private StructuredPropertyGraphEdges() {}

  /**
   * Whether relationship structured properties are enabled: {@code
   * featureFlags.structuredPropertyGraphEdgesEnabled} is on and the graph service is one that can
   * store their edges. Neo4j can't: their relationship types are urns, which Neo4j doesn't accept
   * as relationship labels, and it doesn't record an edge's lifecycleOwner.
   */
  public static boolean enabled(boolean featureFlag, String graphServiceType) {
    return featureFlag && !"neo4j".equalsIgnoreCase(graphServiceType);
  }
}
