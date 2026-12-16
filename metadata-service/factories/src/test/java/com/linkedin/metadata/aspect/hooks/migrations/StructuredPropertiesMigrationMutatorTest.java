package com.linkedin.metadata.aspect.hooks.migrations;

import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotSame;

import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.structured.AttributedPropertyValues;
import com.linkedin.structured.AttributedPropertyValuesArray;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import java.util.List;
import org.testng.annotations.Test;

public class StructuredPropertiesMigrationMutatorTest {

  private static final Urn MANUAL = UrnUtils.getUrn("urn:li:structuredProperty:manual");
  private static final Urn SOURCED = UrnUtils.getUrn("urn:li:structuredProperty:sourced");
  private static final Urn MIGRATED = UrnUtils.getUrn("urn:li:structuredProperty:migrated");
  private static final Urn SOURCE = UrnUtils.getUrn("urn:li:dataHubAction:automation");

  private final StructuredPropertiesMigrationMutator mutator =
      new StructuredPropertiesMigrationMutator();

  @Test
  public void testBackfillsWhatEachEntryAssignedUnderItsSource() {
    MetadataAttribution attribution =
        new MetadataAttribution()
            .setSource(SOURCE)
            .setActor(UrnUtils.getUrn("urn:li:corpuser:datahub"))
            .setTime(1L);
    AttributedPropertyValuesArray existing =
        new AttributedPropertyValuesArray(new AttributedPropertyValues().setValues(values("kept")));
    StructuredProperties original =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(MANUAL)
                        .setValues(values("a"))
                        .setAttribution(
                            new MetadataAttribution()
                                .setActor(UrnUtils.getUrn("urn:li:corpuser:user"))
                                .setTime(1L)),
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(SOURCED)
                        .setValues(values("b"))
                        .setAttribution(attribution),
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(MIGRATED)
                        .setValues(values("kept"))
                        .setAttributedValues(existing)));

    StructuredProperties migrated =
        new StructuredProperties(mutator.transform(original, mock(RetrieverContext.class)).data());

    assertNotSame(migrated.data(), original.data());
    assertFalse(original.getProperties().get(0).hasAttributedValues());
    AttributedPropertyValues manual = migrated.getProperties().get(0).getAttributedValues().get(0);
    assertEquals(manual.getValues(), values("a"));
    assertFalse(manual.hasAttribution(), "an attribution without a source means set directly");
    AttributedPropertyValues sourced = migrated.getProperties().get(1).getAttributedValues().get(0);
    assertEquals(sourced.getValues(), values("b"));
    assertEquals(sourced.getAttribution(), attribution);
    assertEquals(migrated.getProperties().get(2).getAttributedValues(), existing);
  }

  @Test
  public void testEmptyAspectIsStillCopied() {
    StructuredProperties original =
        new StructuredProperties().setProperties(new StructuredPropertyValueAssignmentArray());
    StructuredProperties migrated =
        new StructuredProperties(mutator.transform(original, mock(RetrieverContext.class)).data());
    assertNotSame(migrated.data(), original.data());
    assertEquals(migrated.getProperties().size(), 0);
  }

  private static PrimitivePropertyValueArray values(String... values) {
    return new PrimitivePropertyValueArray(
        List.of(values).stream().map(PrimitivePropertyValue::create).toList());
  }
}
