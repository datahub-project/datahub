package com.linkedin.metadata.aspect.patch.builder;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.mxe.MetadataChangeProposal;
import java.net.URISyntaxException;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.tuple.ImmutableTriple;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class StructuredPropertiesPatchBuilderTest {

  private TestableStructuredPropertiesPatchBuilder builder;
  private static final String TEST_ENTITY_URN =
      "urn:li:dataset:(urn:li:dataPlatform:hive,SampleTable,PROD)";
  private static final String TEST_PROPERTY_URN =
      "urn:li:structuredProperty:io.acryl.classification";

  // Test helper class to expose protected method
  private static class TestableStructuredPropertiesPatchBuilder
      extends StructuredPropertiesPatchBuilder {
    public List<ImmutableTriple<String, String, JsonNode>> getTestPathValues() {
      return getPathValues();
    }
  }

  @BeforeMethod
  public void setup() throws URISyntaxException {
    builder = new TestableStructuredPropertiesPatchBuilder();
    builder.urn(Urn.createFromString(TEST_ENTITY_URN));
  }

  @Test
  public void testSetStringProperty() throws URISyntaxException {
    Urn propertyUrn = Urn.createFromString(TEST_PROPERTY_URN);
    builder.setStringProperty(propertyUrn, "confidential");
    builder.build();

    List<ImmutableTriple<String, String, JsonNode>> pathValues = builder.getTestPathValues();
    assertNotNull(pathValues);
    assertEquals(pathValues.size(), 1);

    ImmutableTriple<String, String, JsonNode> operation = pathValues.get(0);
    assertEquals(operation.getLeft(), "add");
    assertTrue(operation.getMiddle().startsWith("/properties/"));
    assertTrue(operation.getRight().isObject());
    assertEquals(operation.getRight().get("propertyUrn").asText(), propertyUrn.toString());

    JsonNode values = operation.getRight().get("values");
    assertNotNull(values);
    assertTrue(values.isArray());
    assertEquals(values.get(0).get("string").asText(), "confidential");
  }

  @Test
  public void testSetNumberProperty() throws URISyntaxException {
    Urn propertyUrn = Urn.createFromString(TEST_PROPERTY_URN);
    builder.setNumberProperty(propertyUrn, 42);
    builder.build();

    List<ImmutableTriple<String, String, JsonNode>> pathValues = builder.getTestPathValues();
    assertNotNull(pathValues);
    assertEquals(pathValues.size(), 1);

    ImmutableTriple<String, String, JsonNode> operation = pathValues.get(0);
    assertEquals(operation.getLeft(), "add");
    assertTrue(operation.getMiddle().startsWith("/properties/"));
    assertTrue(operation.getRight().isObject());
    assertEquals(operation.getRight().get("propertyUrn").asText(), propertyUrn.toString());

    JsonNode values = operation.getRight().get("values");
    assertNotNull(values);
    assertTrue(values.isArray());
    assertEquals(values.get(0).get("double").asInt(), 42);
  }

  @Test
  public void testRemoveProperty() throws URISyntaxException {
    Urn propertyUrn = Urn.createFromString(TEST_PROPERTY_URN);
    builder.removeProperty(propertyUrn);
    builder.build();

    List<ImmutableTriple<String, String, JsonNode>> pathValues = builder.getTestPathValues();
    assertNotNull(pathValues);
    assertEquals(pathValues.size(), 1);

    ImmutableTriple<String, String, JsonNode> operation = pathValues.get(0);
    assertEquals(operation.getLeft(), "remove");
    assertTrue(operation.getMiddle().startsWith("/properties/"));
    assertNull(operation.getRight());
  }

  @Test
  public void testBuildPlainAdd() throws Exception {
    Urn propertyUrn = Urn.createFromString(TEST_PROPERTY_URN);
    MetadataChangeProposal mcp = builder.setStringProperty(propertyUrn, "value").build();

    assertEquals(mcp.getAspect().getContentType(), "application/json-patch+json");

    byte[] bytes = mcp.getAspect().getValue().copyBytes();
    JsonNode payload = new ObjectMapper().readTree(bytes);

    assertTrue(payload.isObject());
    JsonNode patches = payload.get("patch");
    assertTrue(patches.isArray());
    assertEquals(patches.size(), 1);
    JsonNode op = patches.get(0);
    assertEquals(op.get("op").asText(), "add");
    assertTrue(op.get("path").asText().startsWith("/properties/"));
  }

  @Test
  public void testSourceScopedRemoveIsSentAsItsOwnMcp() throws Exception {
    Urn propertyUrn = Urn.createFromString(TEST_PROPERTY_URN);
    Urn source = Urn.createFromString("urn:li:dataHubAction:test");
    builder.setStringProperty(propertyUrn, "value").removeProperty(propertyUrn, source);

    assertThrows(IllegalStateException.class, builder::build);

    List<MetadataChangeProposal> mcps = builder.buildAll();
    assertEquals(mcps.size(), 2);
    ObjectMapper mapper = new ObjectMapper();
    JsonNode writes = mapper.readTree(mcps.get(0).getAspect().getValue().copyBytes());
    JsonNode removes = mapper.readTree(mcps.get(1).getAspect().getValue().copyBytes());
    assertEquals(writes.get("arrayPrimaryKeys").get("properties").size(), 1);
    assertEquals(writes.get("patch").get(0).get("path").asText(), "/properties/" + propertyUrn);
    assertEquals(removes.get("arrayPrimaryKeys").get("properties").size(), 2);
    assertEquals(
        removes.get("patch").get(0).get("path").asText(),
        "/properties/" + propertyUrn + "/" + source);
  }

  @Test
  public void testBuildAllKeepsCallOrderAcrossKeyGroups() throws Exception {
    Urn propertyUrn = Urn.createFromString(TEST_PROPERTY_URN);
    Urn otherUrn = Urn.createFromString("urn:li:structuredProperty:io.acryl.other");
    Urn source = Urn.createFromString("urn:li:dataHubAction:test");
    builder
        .setStringProperty(otherUrn, "a")
        .removeProperty(propertyUrn, source)
        .setStringProperty(propertyUrn, "b");

    ObjectMapper mapper = new ObjectMapper();
    List<String> paths = new java.util.ArrayList<>();
    for (MetadataChangeProposal mcp : builder.buildAll()) {
      JsonNode payload = mapper.readTree(mcp.getAspect().getValue().copyBytes());
      assertEquals(payload.get("patch").size(), 1);
      paths.add(
          payload.get("patch").get(0).get("op").asText()
              + " "
              + payload.get("patch").get(0).get("path").asText());
    }
    assertEquals(
        paths,
        List.of(
            "add /properties/" + otherUrn,
            "remove /properties/" + propertyUrn + "/" + source,
            "add /properties/" + propertyUrn));
  }

  @Test
  public void testBuildAllSendsOneMcpPerKeyWhenPropertiesDiffer() throws Exception {
    Urn source = Urn.createFromString("urn:li:dataHubAction:test");
    for (int i = 0; i < 5; i++) {
      builder
          .setStringProperty(
              Urn.createFromString("urn:li:structuredProperty:io.acryl.written" + i), "a")
          .removeProperty(
              Urn.createFromString("urn:li:structuredProperty:io.acryl.removed" + i), source);
    }

    ObjectMapper mapper = new ObjectMapper();
    List<String> keys = new java.util.ArrayList<>();
    List<List<String>> ops = new java.util.ArrayList<>();
    for (MetadataChangeProposal mcp : builder.buildAll()) {
      JsonNode payload = mapper.readTree(mcp.getAspect().getValue().copyBytes());
      keys.add(payload.get("arrayPrimaryKeys").get("properties").toString());
      List<String> mcpOps = new java.util.ArrayList<>();
      payload
          .get("patch")
          .forEach(op -> mcpOps.add(op.get("op").asText() + " " + op.get("path").asText()));
      ops.add(mcpOps);
    }

    assertEquals(
        keys, List.of("[\"propertyUrn\"]", "[\"propertyUrn\",\"attribution\u241fsource\"]"));
    List<String> writes = new java.util.ArrayList<>();
    List<String> removes = new java.util.ArrayList<>();
    for (int i = 0; i < 5; i++) {
      writes.add("add /properties/urn:li:structuredProperty:io.acryl.written" + i);
      removes.add(
          "remove /properties/urn:li:structuredProperty:io.acryl.removed" + i + "/" + source);
    }
    assertEquals(ops, List.of(writes, removes));
  }

  @Test
  public void testBuildAllWithoutOperationsThrows() {
    assertThrows(IllegalArgumentException.class, builder::buildAll);
  }

  @Test
  public void testGetJsonPatchUsesTheSourceKeyForSourceScopedRemovesAlone() throws Exception {
    Urn propertyUrn = Urn.createFromString(TEST_PROPERTY_URN);
    Urn source = Urn.createFromString("urn:li:dataHubAction:test");

    GenericJsonPatch patch = builder.removeProperty(propertyUrn, source).getJsonPatch();

    assertEquals(
        patch.getArrayPrimaryKeys(),
        Map.of("properties", List.of("propertyUrn", "attribution\u241fsource")));
    assertEquals(patch.getPatch().size(), 1);
  }

  @Test
  public void testGetJsonPatchRejectsSourceScopedRemovesAlongWithOtherOperations()
      throws Exception {
    Urn propertyUrn = Urn.createFromString(TEST_PROPERTY_URN);
    builder
        .setStringProperty(propertyUrn, "value")
        .removeProperty(propertyUrn, Urn.createFromString("urn:li:dataHubAction:test"));

    assertThrows(IllegalStateException.class, builder::getJsonPatch);
  }

  @Test
  public void testSourceScopedSetIsSentUnderItsSource() throws Exception {
    Urn propertyUrn = Urn.createFromString(TEST_PROPERTY_URN);
    Urn source = Urn.createFromString("urn:li:dataHubAction:test");
    builder.setStringProperty(propertyUrn, "plain").setStringProperty(propertyUrn, "mine", source);

    assertThrows(IllegalStateException.class, builder::build);

    List<MetadataChangeProposal> mcps = builder.buildAll();
    assertEquals(mcps.size(), 2);
    ObjectMapper mapper = new ObjectMapper();
    JsonNode sourced = mapper.readTree(mcps.get(1).getAspect().getValue().copyBytes());
    assertEquals(sourced.get("arrayPrimaryKeys").get("properties").size(), 2);
    JsonNode op = sourced.get("patch").get(0);
    assertEquals(op.get("path").asText(), "/properties/" + propertyUrn + "/" + source);
    assertEquals(op.get("value").get("attribution").get("source").asText(), source.toString());
    assertEquals(op.get("value").get("values").get(0).get("string").asText(), "mine");
  }
}
