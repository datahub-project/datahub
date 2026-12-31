package com.linkedin.datahub.graphql.resolvers.glossary;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;

import com.linkedin.common.GlossaryTermUrnArray;
import com.linkedin.common.urn.GlossaryTermUrn;
import com.linkedin.datahub.graphql.generated.TermRelationshipType;
import com.linkedin.glossary.GlossaryRelatedTerms;
import java.util.List;
import org.testng.annotations.Test;

public class RelatedTermsFieldsTest {

  private static final GlossaryTermUrn TERM = new GlossaryTermUrn("test-id-1");

  @Test
  public void testEachTypeWritesItsOwnList() {
    for (TermRelationshipType type : TermRelationshipType.values()) {
      final GlossaryRelatedTerms relatedTerms = new GlossaryRelatedTerms();
      RelatedTermsFields.getOrCreate(relatedTerms, type).add(TERM);

      assertEquals(
          storedLists(relatedTerms).stream().filter(list -> list != null).count(),
          1L,
          "only one list is set for " + type);
      assertEquals(RelatedTermsFields.get(relatedTerms, type), new GlossaryTermUrnArray(TERM));
    }
  }

  @Test
  public void testNewTypesUseTheirModelFields() {
    final GlossaryRelatedTerms relatedTerms = new GlossaryRelatedTerms();
    relatedTerms.setRelatedTerms(new GlossaryTermUrnArray(TERM));
    relatedTerms.setValues(new GlossaryTermUrnArray());

    assertSame(
        RelatedTermsFields.get(relatedTerms, TermRelationshipType.isRelatedTo),
        relatedTerms.getRelatedTerms());
    assertSame(
        RelatedTermsFields.getOrCreate(relatedTerms, TermRelationshipType.hasValue),
        relatedTerms.getValues());
  }

  @Test
  public void testGetReturnsNullWhenNothingIsStored() {
    assertNull(RelatedTermsFields.get(new GlossaryRelatedTerms(), TermRelationshipType.hasValue));
  }

  private static List<GlossaryTermUrnArray> storedLists(GlossaryRelatedTerms relatedTerms) {
    return java.util.Arrays.asList(
        relatedTerms.hasIsRelatedTerms() ? relatedTerms.getIsRelatedTerms() : null,
        relatedTerms.hasHasRelatedTerms() ? relatedTerms.getHasRelatedTerms() : null,
        relatedTerms.hasRelatedTerms() ? relatedTerms.getRelatedTerms() : null,
        relatedTerms.hasValues() ? relatedTerms.getValues() : null,
        relatedTerms.hasSynonymOf() ? relatedTerms.getSynonymOf() : null,
        relatedTerms.hasAntonymOf() ? relatedTerms.getAntonymOf() : null,
        relatedTerms.hasTranslatesTo() ? relatedTerms.getTranslatesTo() : null);
  }
}
