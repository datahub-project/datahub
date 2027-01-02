package com.linkedin.metadata.utils;

import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_URN;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.key.CorpUserKey;
import com.linkedin.metadata.key.DataPlatformKey;
import com.linkedin.metadata.key.DatasetKey;
import com.linkedin.metadata.key.SchemaFieldKey;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.testng.annotations.Test;

public class RetiredReferencesTest {

  private static final String USER = "urn:li:corpuser:datahub";
  private static final String NESTED_RETIRED_URN =
      "urn:li:schemaField:(" + RETIRED_ENTITY_URN + ",col_a)";

  private final EntityRegistry registry = registry(RetiredNamesForTests.TOMBSTONE);

  @Test
  public void testUrnsOfRetiredTypes() {
    assertTrue(isRetiredReference(RETIRED_ENTITY_URN));
    assertTrue(isRetiredReference("urn:li:OldThing:x"));
    // Prefixes, as policy criteria match urns by.
    assertTrue(isRetiredReference("urn:li:oldThing:"));
    assertTrue(isRetiredReference("urn:li:oldThing"));
  }

  @Test
  public void testUrnsNestingARetiredType() {
    assertTrue(isRetiredReference(NESTED_RETIRED_URN));
    // Only a urn of a registered type has key fields to nest another urn in.
    assertFalse(isRetiredReference("urn:li:neverRegistered:(" + RETIRED_ENTITY_URN + ",x)"));
  }

  @Test
  public void testOtherValues() {
    for (String value :
        Arrays.asList(
            null,
            "oldThing",
            "urn:li:",
            USER,
            "urn:li:neverRegistered:x",
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,t,PROD),col_a)",
            // Malformed: left for validation to reject.
            "urn:li:schemaField:(" + RETIRED_ENTITY_URN)) {
      assertFalse(isRetiredReference(value), value);
    }
  }

  @Test
  public void testInUrnFields() {
    Ownership ownership =
        ownership(USER, RETIRED_ENTITY_URN, NESTED_RETIRED_URN, "urn:li:neverRegistered:x");

    assertEquals(
        RetiredReferences.inUrnFields(ownership, registry),
        Set.of(RETIRED_ENTITY_URN, NESTED_RETIRED_URN));
  }

  @Test
  public void testNothingFoundWithoutARetiredEntityType() {
    assertEquals(
        RetiredReferences.inUrnFields(ownership(RETIRED_ENTITY_URN), registry(RetiredNames.EMPTY)),
        Set.of());
    assertEquals(RetiredReferences.inUrnFields(null, registry), Set.of());
  }

  private boolean isRetiredReference(String value) {
    return RetiredReferences.isRetiredReference(registry, RetiredNamesForTests.TOMBSTONE, value);
  }

  private static Ownership ownership(String... owners) {
    OwnerArray array = new OwnerArray();
    for (String owner : owners) {
      array.add(new Owner().setOwner(UrnUtils.getUrn(owner)).setType(OwnershipType.DATAOWNER));
    }
    return new Ownership().setOwners(array);
  }

  private static EntityRegistry registry(RetiredNames retiredNames) {
    Map<String, Optional<EntitySpec>> entities =
        Map.of(
            "corpuser", entity(new CorpUserKey()),
            "dataset", entity(new DatasetKey()),
            "dataPlatform", entity(new DataPlatformKey()),
            "schemaField", entity(new SchemaFieldKey()));
    EntityRegistry registry = mock(EntityRegistry.class);
    when(registry.getRetiredNames()).thenReturn(retiredNames);
    when(registry.findEntitySpec(anyString()))
        .thenAnswer(call -> entities.getOrDefault(call.getArgument(0), Optional.empty()));
    return registry;
  }

  private static Optional<EntitySpec> entity(RecordTemplate key) {
    AspectSpec keySpec = mock(AspectSpec.class);
    when(keySpec.getPegasusSchema()).thenReturn(key.schema());
    doReturn(key.getClass()).when(keySpec).getDataTemplateClass();
    EntitySpec entitySpec = mock(EntitySpec.class);
    when(entitySpec.getKeyAspectSpec()).thenReturn(keySpec);
    return Optional.of(entitySpec);
  }
}
