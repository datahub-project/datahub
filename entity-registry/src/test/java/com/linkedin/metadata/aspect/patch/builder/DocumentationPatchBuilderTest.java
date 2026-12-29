package com.linkedin.metadata.aspect.patch.builder;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.Documentation;
import com.linkedin.common.DocumentationAssociation;
import com.linkedin.common.DocumentationAssociationArray;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.patch.template.common.GenericPatchTemplate;
import com.linkedin.mxe.MetadataChangeProposal;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.tuple.ImmutableTriple;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DocumentationPatchBuilderTest {

  private TestableDocumentationPatchBuilder builder;
  private static final String TEST_ENTITY_URN =
      "urn:li:dataset:(urn:li:dataPlatform:hive,SampleTable,PROD)";
  private static final String TEST_SOURCE_URN = "urn:li:corpuser:docBot";

  // Test helper class to expose protected method
  private static class TestableDocumentationPatchBuilder extends DocumentationPatchBuilder {
    public List<ImmutableTriple<String, String, JsonNode>> getTestPathValues() {
      return getPathValues();
    }
  }

  @BeforeMethod
  public void setup() throws URISyntaxException {
    builder = new TestableDocumentationPatchBuilder();
    builder.urn(Urn.createFromString(TEST_ENTITY_URN));
  }

  @Test
  public void testAddDocumentationUnattributed() throws URISyntaxException {
    builder.addDocumentation("Some documentation text");
    builder.build();

    List<ImmutableTriple<String, String, JsonNode>> pathValues = builder.getTestPathValues();
    assertNotNull(pathValues);
    assertEquals(pathValues.size(), 1);

    ImmutableTriple<String, String, JsonNode> operation = pathValues.get(0);
    assertEquals(operation.getLeft(), "add");
    // Trailing slash indicates unattributed documentation
    assertEquals(operation.getMiddle(), "/documentations/");
    assertTrue(operation.getRight().isObject());
    assertEquals(operation.getRight().get("documentation").asText(), "Some documentation text");
    assertNull(operation.getRight().get("attribution"));
  }

  @Test
  public void testRemoveDocumentationSpecific() throws URISyntaxException {
    Urn sourceUrn = Urn.createFromString(TEST_SOURCE_URN);
    builder.removeDocumentation(sourceUrn);
    builder.build();

    List<ImmutableTriple<String, String, JsonNode>> pathValues = builder.getTestPathValues();
    assertNotNull(pathValues);
    assertEquals(pathValues.size(), 1);

    ImmutableTriple<String, String, JsonNode> operation = pathValues.get(0);
    assertEquals(operation.getLeft(), "remove");
    assertTrue(operation.getMiddle().startsWith("/documentations/"));
    assertTrue(operation.getMiddle().length() > "/documentations/".length());
    assertNull(operation.getRight());
  }

  @Test
  public void testRemoveDocumentationAll() throws URISyntaxException {
    builder.removeDocumentation();
    builder.build();

    List<ImmutableTriple<String, String, JsonNode>> pathValues = builder.getTestPathValues();
    assertNotNull(pathValues);
    assertEquals(pathValues.size(), 1);

    ImmutableTriple<String, String, JsonNode> operation = pathValues.get(0);
    assertEquals(operation.getLeft(), "remove");
    // Remove all: no trailing slash
    assertEquals(operation.getMiddle(), "/documentations");
    assertNull(operation.getRight());
  }

  @Test
  public void testAttributedAssociationReplacesOnlyItsOwnSourceEntry() throws Exception {
    Urn source = UrnUtils.getUrn(TEST_SOURCE_URN);
    DocumentationAssociation userEntry =
        new DocumentationAssociation()
            .setDocumentation("Written in the UI")
            .setAttribution(
                new MetadataAttribution()
                    .setTime(1L)
                    .setActor(UrnUtils.getUrn("urn:li:corpuser:someone"))
                    .setSourceDetail(new StringMap(Map.of("ui", "true"))));
    Documentation stored =
        new Documentation()
            .setDocumentations(
                new DocumentationAssociationArray(
                    userEntry, sourceEntry("Text from the previous run", source, 2L)));

    Documentation once = apply(stored, sourceEntry("Text from this run", source, 3L));
    Documentation twice = apply(once, sourceEntry("Text from this run", source, 3L));

    assertEquals(twice, once);
    assertEquals(once.getDocumentations().size(), 2);
    assertTrue(
        once.getDocumentations().stream()
            .anyMatch(
                d ->
                    d.getDocumentation().equals(userEntry.getDocumentation())
                        && "true".equals(d.getAttribution().getSourceDetail().get("ui"))));
    DocumentationAssociation replaced =
        once.getDocumentations().stream()
            .filter(d -> d.getAttribution().hasSource())
            .findFirst()
            .orElseThrow();
    assertEquals(replaced.getDocumentation(), "Text from this run");
    assertEquals(replaced.getAttribution().getSource(), source);
    assertEquals(replaced.getAttribution().getTime(), Long.valueOf(3L));
  }

  @Test(expectedExceptions = IllegalArgumentException.class)
  public void testAttributedAssociationWithoutSourceIsRejected() {
    builder.addDocumentation(
        new DocumentationAssociation()
            .setDocumentation("No source")
            .setAttribution(
                new MetadataAttribution()
                    .setTime(1L)
                    .setActor(UrnUtils.getUrn("urn:li:corpuser:datahub"))));
  }

  private static DocumentationAssociation sourceEntry(String text, Urn source, long time) {
    return new DocumentationAssociation()
        .setDocumentation(text)
        .setAttribution(
            new MetadataAttribution()
                .setTime(time)
                .setActor(UrnUtils.getUrn("urn:li:corpuser:datahub"))
                .setSource(source));
  }

  private static Documentation apply(Documentation stored, DocumentationAssociation entry)
      throws Exception {
    return apply(stored, new DocumentationPatchBuilder().addDocumentation(entry));
  }

  @Test
  public void testAttributedAddReplacesItsOwnEntryOnEveryPatch() throws Exception {
    Urn source = UrnUtils.getUrn(TEST_SOURCE_URN);
    Documentation stored =
        new Documentation()
            .setDocumentations(
                new DocumentationAssociationArray(
                    new DocumentationAssociation()
                        .setDocumentation("Written in the UI")
                        .setAttribution(
                            new MetadataAttribution()
                                .setTime(1L)
                                .setActor(UrnUtils.getUrn("urn:li:corpuser:someone"))
                                .setSourceDetail(new StringMap(Map.of("ui", "true"))))));

    for (String text : List.of("first", "second", "third")) {
      stored = apply(stored, new DocumentationPatchBuilder().addDocumentation(text, source));
    }

    assertEquals(stored.getDocumentations().size(), 2);
    DocumentationAssociation fromSource =
        stored.getDocumentations().stream()
            .filter(d -> d.getAttribution().hasSource())
            .findFirst()
            .orElseThrow();
    assertEquals(fromSource.getDocumentation(), "third");
    assertEquals(fromSource.getAttribution().getSource(), source);
    assertNotNull(fromSource.getAttribution().getActor());
    assertTrue(
        stored.getDocumentations().stream()
            .anyMatch(d -> d.getDocumentation().equals("Written in the UI")));
  }

  @Test
  public void testAssociationKeepsTheCallersAttribution() throws Exception {
    Urn source = UrnUtils.getUrn(TEST_SOURCE_URN);
    Urn actor = UrnUtils.getUrn("urn:li:corpuser:docBot");
    Documentation result =
        apply(
            new Documentation().setDocumentations(new DocumentationAssociationArray()),
            new DocumentationPatchBuilder()
                .addDocumentation(
                    new DocumentationAssociation()
                        .setDocumentation("From a bot")
                        .setAttribution(
                            new MetadataAttribution()
                                .setTime(7L)
                                .setActor(actor)
                                .setSource(source))));

    assertEquals(result.getDocumentations().size(), 1);
    MetadataAttribution attribution = result.getDocumentations().get(0).getAttribution();
    assertEquals(attribution.getActor(), actor);
    assertEquals(attribution.getSource(), source);
    assertEquals(attribution.getTime(), Long.valueOf(7L));
  }

  private static Documentation apply(Documentation stored, DocumentationPatchBuilder patch)
      throws Exception {
    MetadataChangeProposal proposal = patch.urn(Urn.createFromString(TEST_ENTITY_URN)).build();
    GenericJsonPatch genericPatch =
        new ObjectMapper()
            .readValue(
                proposal.getAspect().getValue().asString(StandardCharsets.UTF_8),
                GenericJsonPatch.class);
    return GenericPatchTemplate.<Documentation>builder()
        .genericJsonPatch(genericPatch)
        .templateType(Documentation.class)
        .templateDefault(new Documentation())
        .build()
        .applyPatch(stored);
  }
}
