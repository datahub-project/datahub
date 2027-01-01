package com.linkedin.metadata.utils.retired;

/** How to find the records whose field holds a given reference. */
public enum ReferenceLookup {
  /** The field is a relationship: the graph has an edge to the referenced urn. */
  EDGE,
  /** The field is searchable: a search query finds the records. */
  SEARCH,
  /** Neither: every record of the aspect has to be read. */
  SCAN
}
