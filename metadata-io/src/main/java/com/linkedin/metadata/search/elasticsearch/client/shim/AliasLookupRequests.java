package com.linkedin.metadata.search.elasticsearch.client.shim;

import javax.annotation.Nonnull;
import org.opensearch.action.admin.indices.alias.get.GetAliasesRequest;

/**
 * Shapes alias lookups so they are authorized for users whose permissions are scoped to an index
 * pattern.
 *
 * <p>A lookup by alias name alone, {@code GET /_alias/<name>}, names no index. OpenSearch Security
 * does not authorize it under a pattern-scoped grant such as {@code <prefix>*}, even when the alias
 * and its backing indices all match the pattern. The index-first form, {@code GET
 * /<name>/_alias/<name>}, resolves the name to its backing indices before authorization and returns
 * the same aliases. Every engine shim applies this to the requests it sends so that they have one
 * shape.
 */
public final class AliasLookupRequests {

  private static final String ALL = "_all";

  private AliasLookupRequests() {}

  /**
   * Returns an index-first copy of a request that looks up exactly one alias name without naming
   * any index, and returns every other request unchanged.
   *
   * <p>Requests with several alias names are left alone because their meaning would change: with
   * index-first resolution a single missing name fails the whole request, where the alias-first
   * form still returns the aliases that exist.
   *
   * <p>The caller's request is never modified, since callers may send the same object again.
   */
  @Nonnull
  public static GetAliasesRequest indexScoped(@Nonnull GetAliasesRequest request) {
    String[] aliases = request.aliases();
    if (!isEmpty(request.indices()) || aliases == null || aliases.length != 1) {
      return request;
    }
    String name = aliases[0];
    if (!isConcreteName(name)) {
      return request;
    }

    return new GetAliasesRequest(name)
        .indices(name)
        .indicesOptions(request.indicesOptions())
        .local(request.local());
  }

  private static boolean isEmpty(String[] values) {
    return values == null || values.length == 0;
  }

  private static boolean isConcreteName(String name) {
    return name != null
        && !name.isEmpty()
        && !ALL.equalsIgnoreCase(name)
        && name.indexOf('*') < 0
        && name.indexOf(',') < 0
        && name.charAt(0) != '-';
  }
}
