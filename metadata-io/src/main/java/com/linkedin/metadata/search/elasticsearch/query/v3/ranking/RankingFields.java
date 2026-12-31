package com.linkedin.metadata.search.elasticsearch.query.v3.ranking;

import java.util.List;
import javax.annotation.Nonnull;

/**
 * The name fields a search queries, for the name-based engine-stage signals. Built by the query
 * builder from the same field configs it writes into the render context, so a template's {@code
 * fields} override shapes the signals and the query alike.
 *
 * @param nameText analyzed {@code .text} fields of the {@code name} label, in query order
 * @param qualifiedNameText analyzed {@code .text} fields of the {@code qualifiedName} label
 * @param nameKeyword keyword field of the {@code name} label
 * @param qualifiedNameKeyword keyword field of the {@code qualifiedName} label
 * @param idKeyword keyword field of the {@code id} label
 */
public record RankingFields(
    @Nonnull List<String> nameText,
    @Nonnull List<String> qualifiedNameText,
    @Nonnull String nameKeyword,
    @Nonnull String qualifiedNameKeyword,
    @Nonnull String idKeyword) {

  public RankingFields {
    nameText = List.copyOf(nameText);
    qualifiedNameText = List.copyOf(qualifiedNameText);
  }
}
