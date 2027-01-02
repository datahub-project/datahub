package com.linkedin.metadata.utils.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.metadata.models.registry.EntityRegistry;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.testng.annotations.Test;

public class ReferenceValuesTest {

  private static final EntityRegistry REGISTRY = TestOperationContexts.defaultEntityRegistry();

  @Test
  public void testArrayElementsAndHolder() {
    DataMap criterion = new DataMap(Map.of("field", "_entityType", "values", list("a", "b")));
    DataMap data = new DataMap(Map.of("criteria", list(criterion)));

    List<ReferenceValues.Value> values = ReferenceValues.read(data, "/criteria/*/values/*");

    assertEquals(values.stream().map(ReferenceValues.Value::value).toList(), List.of("a", "b"));
    assertEquals(values.get(0).path(), "/criteria/*/values/*");
    assertSame(values.get(0).holder(), criterion);
  }

  /** A map value is reported under its key, so values under different keys don't mix. */
  @Test
  public void testMapValuesAndKeys() {
    DataMap data = new DataMap(Map.of("qualifier", new DataMap(Map.of("allowedTypes", list("x")))));

    assertEquals(
        ReferenceValues.read(data, "/qualifier/*/*").get(0).path(), "/qualifier/allowedTypes/*");
    assertEquals(
        ReferenceValues.read(data, "/qualifier/$key").stream()
            .map(ReferenceValues.Value::value)
            .toList(),
        List.of("allowedTypes"));
  }

  @Test
  public void testRecursionCollectsEveryStringBelow() {
    DataMap child = new DataMap(Map.of("owner", "urn:li:corpuser:b"));
    DataMap data =
        new DataMap(Map.of("children", list(new DataMap(Map.of("children", list(child))))));

    List<ReferenceValues.Value> values = ReferenceValues.read(data, "/children/*/**");

    assertEquals(values.size(), 1);
    assertEquals(values.get(0).value(), "urn:li:corpuser:b");
    assertEquals(values.get(0).path(), "/children/*/**");
  }

  /** Below a cut, a map key that can't be a field name, such as a urn, is read as a value. */
  @Test
  public void testRecursionReadsMapKeysThatCannotBeFieldNames() {
    DataMap byOwner = new DataMap(Map.of("urn:li:corpuser:key", "value"));
    DataMap data = new DataMap(Map.of("children", list(new DataMap(Map.of("byOwner", byOwner)))));

    assertEquals(
        ReferenceValues.read(data, "/children/*/**").stream()
            .map(ReferenceValues.Value::value)
            .collect(Collectors.toSet()),
        Set.of("urn:li:corpuser:key", "value"));
  }

  @Test
  public void testMissingOrDifferentlyShapedDataReadsNothing() {
    DataMap data = new DataMap(Map.of("name", "n", "count", 3));

    assertTrue(ReferenceValues.read(data, "/missing/*").isEmpty());
    assertTrue(ReferenceValues.read(data, "/name/*").isEmpty());
    assertTrue(ReferenceValues.read(data, "/name/$key").isEmpty());
    assertTrue(ReferenceValues.read(data, "/count").isEmpty());
  }

  @Test
  public void testUrnTyped() {
    assertTrue(ReferenceValues.isUrnTyped(schema("ownership"), "/owners/*/owner"));
    assertTrue(ReferenceValues.isUrnTyped(schema("propertyDefinition"), "/entityTypes/*"));
    assertTrue(ReferenceValues.isUrnTyped(schema("ownership"), "/ownerTypes/*/*"));
  }

  @Test
  public void testNotUrnTyped() {
    assertFalse(ReferenceValues.isUrnTyped(schema("ownership"), "/ownerTypes/$key"));
    assertFalse(ReferenceValues.isUrnTyped(schema("dataHubPolicyInfo"), "/resources/resources/*"));
    // A union member, a plain string.
    assertFalse(
        ReferenceValues.isUrnTyped(schema("propertyDefinition"), "/allowedValues/*/value/string"));
    assertFalse(ReferenceValues.isUrnTyped(schema("ownership"), "/owners/*/missing"));
    assertFalse(ReferenceValues.isUrnTyped(schema("ownership"), "/owners/*/owner/*"));
    assertFalse(ReferenceValues.isUrnTyped(schema("ownership"), "/owners/*/**"));
  }

  private static RecordDataSchema schema(String aspectName) {
    return REGISTRY.getAspectSpecs().get(aspectName).getPegasusSchema();
  }

  private static DataList list(Object... values) {
    return new DataList(List.of(values));
  }
}
