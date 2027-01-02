package com.linkedin.metadata.utils.retired;

import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_TYPE;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_URN;
import static com.linkedin.metadata.utils.RetiredNamesForTests.TOMBSTONE;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

import com.linkedin.data.DataMap;
import com.linkedin.metadata.models.registry.EntityRegistry;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.Test;

public class RetiredReferenceValuesTest {

  private static final EntityRegistry REGISTRY = TestOperationContexts.defaultEntityRegistry();

  private static final ReferenceField URN_FIELD = field("/owner", ReferenceKind.URN);
  private static final ReferenceField TYPE_FIELD = field("/types/*", ReferenceKind.TYPE_NAME);
  private static final ReferenceField CRITERION =
      field("/criteria/*/values/*", ReferenceKind.TYPE_NAME);

  @Test
  public void testUrnAndEntityTypeUrnOfTheRetiredType() {
    assertEquals(reference(URN_FIELD, RETIRED_ENTITY_URN, null), RETIRED_ENTITY_URN);
    assertEquals(
        reference(URN_FIELD, "urn:li:entityType:datahub." + RETIRED_ENTITY_TYPE, null),
        RETIRED_ENTITY_TYPE.toLowerCase(Locale.ROOT));
    assertNull(reference(URN_FIELD, "urn:li:corpuser:jdoe", null));
  }

  @Test
  public void testTypeNameMatchesInAnyCase() {
    assertEquals(
        reference(TYPE_FIELD, RETIRED_ENTITY_TYPE.toUpperCase(Locale.ROOT), null),
        RETIRED_ENTITY_TYPE.toLowerCase(Locale.ROOT));
    // A urn field's plain strings aren't type names.
    assertNull(reference(URN_FIELD, RETIRED_ENTITY_TYPE, null));
  }

  /** A criterion value is a type only when the criterion's field names types. */
  @Test
  public void testCriterionValueNeedsATypeField() {
    assertEquals(
        reference(CRITERION, RETIRED_ENTITY_TYPE, criterion("_entityType")),
        RETIRED_ENTITY_TYPE.toLowerCase(Locale.ROOT));
    assertNull(reference(CRITERION, RETIRED_ENTITY_TYPE, criterion("name")));
  }

  private static String reference(
      final ReferenceField field, final String value, final DataMap holder) {
    return RetiredReferenceValues.retiredReference(
        field, new ReferenceValues.Value(field.path(), value, holder), REGISTRY, TOMBSTONE);
  }

  private static DataMap criterion(final String field) {
    return new DataMap(Map.of("field", field));
  }

  private static ReferenceField field(final String path, final ReferenceKind kind) {
    return new ReferenceField(
        "anAspect",
        path,
        kind,
        Set.of(ReferenceField.ANY_TYPE),
        FieldShape.LIST,
        ReferenceLookup.SCAN,
        ReferenceRule.SUPPORT,
        null);
  }
}
