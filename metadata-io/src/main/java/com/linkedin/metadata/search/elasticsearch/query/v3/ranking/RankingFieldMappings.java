package com.linkedin.metadata.search.elasticsearch.query.v3.ranking;

import com.linkedin.common.urn.Urn;
import java.util.function.BiPredicate;
import java.util.function.Function;
import javax.annotation.Nonnull;

/**
 * How the indices a search reads map the fields its engine-stage continuous signals read. A decay
 * or {@code field_value_factor} on a field an index does not map fails every shard of that index,
 * so a signal whose field is not mapped on every searched index is neutral instead.
 *
 * @param numericProperty the index field of a structured property with a numeric definition that
 *     every searched index maps as a number, or null, which leaves a {@code STRUCTURED_PROPERTY}
 *     signal neutral
 * @param mapped whether every searched index maps a {@code FIELD_NUMBER} field as a number, or a
 *     {@code FIELD_AGE_DAYS} field as a date (the second argument is true for a date)
 */
public record RankingFieldMappings(
    @Nonnull Function<Urn, String> numericProperty, @Nonnull BiPredicate<String, Boolean> mapped) {

  /** No structured property resolves, and every other field reads as mapped. */
  public static final RankingFieldMappings NO_PROPERTIES = allMapped(urn -> null);

  /** Every field reads as mapped, as a write-time check compiles a template. */
  @Nonnull
  public static RankingFieldMappings allMapped(@Nonnull Function<Urn, String> numericProperty) {
    return new RankingFieldMappings(numericProperty, (field, date) -> true);
  }
}
