package com.linkedin.metadata.models;

import com.linkedin.metadata.models.annotation.SearchableAnnotation;
import java.util.List;
import java.util.SortedSet;
import java.util.TreeSet;
import javax.annotation.Nonnull;

/**
 * The definition of an aspect's search field and relationship names: the names an aspect writes to
 * V2 search documents and graph edges, which don't record the aspect that wrote them. A retired
 * aspect's tombstone lists these names so its cleanup can find that data, and the cleanup keeps any
 * name a live aspect still has. Derive both from {@link #of}, so they can't disagree.
 *
 * <p>Read from the aspect's annotations, as {@code SearchDocumentTransformer} writes them. Fields
 * that code writes for one aspect by name, such as those of {@code structuredProperties} and {@code
 * semanticContent}, aren't annotations, so they aren't listed. Field name aliases aren't fields,
 * and Search V3 names aren't V2 fields, so neither is listed either.
 *
 * @param searchFields the V2 search document fields: each Searchable field's name, with its
 *     hasValues, numValues and system-modified-at fields when set, and each SearchScore and
 *     SearchableRef field's name. Sorted, without duplicates.
 * @param relationships each Relationship name. Sorted, without duplicates.
 */
public record AspectIndexNames(
    @Nonnull List<String> searchFields, @Nonnull List<String> relationships) {

  @Nonnull
  public static AspectIndexNames of(@Nonnull final AspectSpec aspectSpec) {
    final SortedSet<String> searchFields = new TreeSet<>();
    for (final SearchableFieldSpec fieldSpec : aspectSpec.getSearchableFieldSpecs()) {
      final SearchableAnnotation annotation = fieldSpec.getSearchableAnnotation();
      searchFields.add(annotation.getFieldName());
      annotation.getHasValuesFieldName().ifPresent(searchFields::add);
      annotation.getNumValuesFieldName().ifPresent(searchFields::add);
      SearchableAnnotation.resolveSystemModifiedAtFieldName(annotation)
          .ifPresent(searchFields::add);
    }
    for (final SearchScoreFieldSpec fieldSpec : aspectSpec.getSearchScoreFieldSpecs()) {
      searchFields.add(fieldSpec.getSearchScoreAnnotation().getFieldName());
    }
    for (final SearchableRefFieldSpec fieldSpec : aspectSpec.getSearchableRefFieldSpecs()) {
      searchFields.add(fieldSpec.getSearchableRefAnnotation().getFieldName());
    }
    final SortedSet<String> relationships = new TreeSet<>();
    for (final RelationshipFieldSpec fieldSpec : aspectSpec.getRelationshipFieldSpecs()) {
      relationships.add(fieldSpec.getRelationshipName());
    }
    return new AspectIndexNames(List.copyOf(searchFields), List.copyOf(relationships));
  }
}
