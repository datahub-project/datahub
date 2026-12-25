package com.linkedin.metadata.service;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME;
import static org.testng.Assert.assertEquals;

import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.Aspect;
import com.linkedin.structured.AttributedPropertyValue;
import com.linkedin.structured.AttributedPropertyValueArray;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertySettings;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

public class StructuredPropertyGraphEdgeExtractorTest {
  private static final Urn ENTITY =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,t,PROD)");
  private static final Urn PROPERTY = UrnUtils.getUrn("urn:li:structuredProperty:governedBy");
  private static final String APPLIED = "urn:li:glossaryTerm:applied";
  private static final String BACKUP = "urn:li:glossaryTerm:backup";

  @Test
  public void testOnlyAppliedValuesHaveEdges() {
    AttributedPropertyValue direct = item(APPLIED);
    AttributedPropertyValue backup =
        item(BACKUP)
            .setAttribution(
                new MetadataAttribution()
                    .setSource(UrnUtils.getUrn("urn:li:dataHubAction:automation"))
                    .setActor(UrnUtils.getUrn("urn:li:corpuser:bot"))
                    .setTime(0L));

    assertEquals(destinations(APPLIED, direct, backup), List.of(APPLIED));
    assertEquals(destinations(BACKUP, backup), List.of(BACKUP), "once it applies, it has an edge");
  }

  private static AttributedPropertyValue item(String value) {
    return new AttributedPropertyValue().setValue(PrimitivePropertyValue.create(value));
  }

  private static List<String> destinations(String applied, AttributedPropertyValue... items) {
    StructuredProperties aspect =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(PROPERTY)
                        .setValues(
                            new PrimitivePropertyValueArray(PrimitivePropertyValue.create(applied)))
                        .setAllAttributedValues(
                            new AttributedPropertyValueArray(Arrays.asList(items)))));
    Map<String, Aspect> property =
        Map.of(
            STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
            new Aspect(
                new StructuredPropertyDefinition()
                    .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.urn"))
                    .data()),
            STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME,
            new Aspect(
                new StructuredPropertySettings()
                    .setIsRelationship(true)
                    .setRelationshipType(UrnUtils.getUrn("urn:li:relationshipType:governedBy"))
                    .data()));
    return StructuredPropertyGraphEdgeExtractor.extractEdges(
            ENTITY, aspect, Map.of(PROPERTY, property), null)
        .stream()
        .map(edge -> edge.getDestination().toString())
        .toList();
  }
}
