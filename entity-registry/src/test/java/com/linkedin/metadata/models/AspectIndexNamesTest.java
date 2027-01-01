package com.linkedin.metadata.models;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;

import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.grammar.PdlSchemaParser;
import com.linkedin.data.schema.resolver.DefaultDataSchemaResolver;
import com.linkedin.data.template.RecordTemplate;
import java.util.List;
import org.testng.annotations.Test;

public class AspectIndexNamesTest {

  /**
   * One field per annotation that names a search field or relationship. Two fields share a
   * hasValues field and two share a relationship, as real aspects do.
   */
  public static final String RETIRABLE_ASPECT_PDL =
      """
      namespace com.datahub.test.retired

      @Aspect = {"name": "retirableAspect"}
      record RetirableAspect {
        @Searchable = {
          "fieldType": "TEXT",
          "hasValuesFieldName": "hasDescription",
          "includeSystemModifiedAt": true
        }
        description: optional string

        @Searchable = {
          "fieldName": "noteText",
          "fieldType": "TEXT",
          "hasValuesFieldName": "hasDescription"
        }
        notes: optional string

        @Searchable = {
          "/*": {
            "fieldType": "KEYWORD",
            "numValuesFieldName": "numLabels",
            "includeSystemModifiedAt": true,
            "systemModifiedAtFieldName": "labelsChangedAt"
          }
        }
        labels: optional array[string]

        @SearchScore = {"fieldName": "usageScore"}
        usage: optional long

        @SearchableRef = {"fieldType": "URN", "refType": "dataset"}
        source: optional string

        @Relationship = {"name": "OwnedBy", "entityTypes": ["corpuser"]}
        owner: optional string

        @Relationship = {"/*": {"name": "OwnedBy", "entityTypes": ["corpGroup"]}}
        ownerGroups: optional array[string]

        @Relationship = {"name": "Contains", "entityTypes": ["dataset"]}
        child: optional string
      }
      """;

  /** The aspect spec built from {@code pdl}, as the registry builds it. */
  public static AspectSpec aspectSpec(String pdl) {
    PdlSchemaParser parser = new PdlSchemaParser(new DefaultDataSchemaResolver());
    parser.parse(pdl);
    assertFalse(parser.hasError(), parser.errorMessage());
    DataSchema schema = parser.topLevelDataSchemas().get(0);
    return new EntitySpecBuilder().buildAspectSpec(schema, RecordTemplate.class);
  }

  @Test
  public void testListsEveryNameTheAnnotationsWriteSortedOnce() {
    AspectIndexNames names = AspectIndexNames.of(aspectSpec(RETIRABLE_ASPECT_PDL));

    assertEquals(
        names.searchFields(),
        List.of(
            "description",
            "descriptionSystemModifiedAt",
            "hasDescription",
            "labels",
            "labelsChangedAt",
            "noteText",
            "numLabels",
            "source",
            "usageScore"));
    assertEquals(names.relationships(), List.of("Contains", "OwnedBy"));
  }

  @Test
  public void testAspectWithoutSearchOrRelationshipAnnotationsHasNoNames() {
    String pdl =
        """
        namespace com.datahub.test.retired

        @Aspect = {"name": "plainAspect"}
        record PlainAspect {
          value: optional string
        }
        """;

    AspectIndexNames names = AspectIndexNames.of(aspectSpec(pdl));

    assertEquals(names.searchFields(), List.of());
    assertEquals(names.relationships(), List.of());
  }
}
