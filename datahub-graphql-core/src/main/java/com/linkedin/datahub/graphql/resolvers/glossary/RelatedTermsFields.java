package com.linkedin.datahub.graphql.resolvers.glossary;

import com.linkedin.common.GlossaryTermUrnArray;
import com.linkedin.datahub.graphql.generated.TermRelationshipType;
import com.linkedin.glossary.GlossaryRelatedTerms;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/** The {@link GlossaryRelatedTerms} list that stores each {@link TermRelationshipType}. */
final class RelatedTermsFields {

  private RelatedTermsFields() {}

  /** The list for the relationship type, or null when the term has none stored. */
  @Nullable
  static GlossaryTermUrnArray get(
      @Nonnull final GlossaryRelatedTerms relatedTerms, @Nonnull final TermRelationshipType type) {
    switch (type) {
      case isA:
        return relatedTerms.hasIsRelatedTerms() ? relatedTerms.getIsRelatedTerms() : null;
      case hasA:
        return relatedTerms.hasHasRelatedTerms() ? relatedTerms.getHasRelatedTerms() : null;
      case isRelatedTo:
        return relatedTerms.hasRelatedTerms() ? relatedTerms.getRelatedTerms() : null;
      case hasValue:
        return relatedTerms.hasValues() ? relatedTerms.getValues() : null;
      case synonymOf:
        return relatedTerms.hasSynonymOf() ? relatedTerms.getSynonymOf() : null;
      case antonymOf:
        return relatedTerms.hasAntonymOf() ? relatedTerms.getAntonymOf() : null;
      case translatesTo:
        return relatedTerms.hasTranslatesTo() ? relatedTerms.getTranslatesTo() : null;
      default:
        throw new IllegalArgumentException("Unsupported relationship type: " + type);
    }
  }

  /** The list for the relationship type, set to an empty list first when the term has none. */
  @Nonnull
  static GlossaryTermUrnArray getOrCreate(
      @Nonnull final GlossaryRelatedTerms relatedTerms, @Nonnull final TermRelationshipType type) {
    final GlossaryTermUrnArray existing = get(relatedTerms, type);
    if (existing != null) {
      return existing;
    }
    final GlossaryTermUrnArray created = new GlossaryTermUrnArray();
    switch (type) {
      case isA:
        relatedTerms.setIsRelatedTerms(created);
        break;
      case hasA:
        relatedTerms.setHasRelatedTerms(created);
        break;
      case isRelatedTo:
        relatedTerms.setRelatedTerms(created);
        break;
      case hasValue:
        relatedTerms.setValues(created);
        break;
      case synonymOf:
        relatedTerms.setSynonymOf(created);
        break;
      case antonymOf:
        relatedTerms.setAntonymOf(created);
        break;
      case translatesTo:
        relatedTerms.setTranslatesTo(created);
        break;
      default:
        throw new IllegalArgumentException("Unsupported relationship type: " + type);
    }
    return created;
  }
}
