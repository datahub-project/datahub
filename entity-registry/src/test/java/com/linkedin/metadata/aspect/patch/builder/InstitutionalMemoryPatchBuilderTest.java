package com.linkedin.metadata.aspect.patch.builder;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.InstitutionalMemory;
import com.linkedin.common.InstitutionalMemoryMetadata;
import com.linkedin.common.InstitutionalMemoryMetadataArray;
import com.linkedin.common.url.Url;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.patch.template.common.GenericPatchTemplate;
import jakarta.json.JsonObject;
import jakarta.json.JsonValue;
import java.util.List;
import org.testng.annotations.Test;

public class InstitutionalMemoryPatchBuilderTest {

  private static final String URL = "https://example.org/a";
  private static final String ENCODED_URL = "https:~1~1example.org~1a";

  @Test
  public void testAddLinkEncodesSlashAndSetsArrayPrimaryKeys() {
    InstitutionalMemoryPatchBuilder builder = new InstitutionalMemoryPatchBuilder();
    builder
        .urn(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,SampleTable,PROD)"))
        .addLink(URL, "design/doc", UrnUtils.getUrn("urn:li:corpuser:datahub"));

    GenericJsonPatch patch = builder.getJsonPatch();
    assertEquals(patch.getArrayPrimaryKeys().get("elements"), List.of("url", "description"));

    GenericJsonPatch.PatchOp op = patch.getPatch().get(0);
    assertEquals(op.getOp(), "add");
    assertEquals(op.getPath(), "/elements/" + ENCODED_URL + "/design~1doc");

    JsonObject value = ((JsonValue) op.getValue()).asJsonObject();
    assertEquals(value.getString("url"), URL);
    assertEquals(value.getString("description"), "design/doc");
    assertNotNull(value.getJsonObject("createStamp"));
    assertEquals(value.getJsonObject("createStamp").getString("actor"), "urn:li:corpuser:datahub");
    assertNotNull(value.getJsonObject("createStamp").get("time"));
  }

  @Test
  public void testAddLinkEncodesTildeBeforeSlash() {
    InstitutionalMemoryPatchBuilder builder = new InstitutionalMemoryPatchBuilder();
    builder.addLink(
        "https://example.org/~user/a", "note~ 1", UrnUtils.getUrn("urn:li:corpuser:datahub"));

    GenericJsonPatch.PatchOp op = builder.getJsonPatch().getPatch().get(0);
    assertEquals(op.getPath(), "/elements/https:~1~1example.org~1~0user~1a/note~0 1");

    JsonObject value = ((JsonValue) op.getValue()).asJsonObject();
    assertEquals(value.getString("url"), "https://example.org/~user/a");
    assertEquals(value.getString("description"), "note~ 1");
  }

  @Test
  public void testRemoveLinkPaths() {
    InstitutionalMemoryPatchBuilder pair = new InstitutionalMemoryPatchBuilder();
    pair.removeLink(URL, "design");
    GenericJsonPatch.PatchOp pairOp = pair.getJsonPatch().getPatch().get(0);
    assertEquals(pairOp.getOp(), "remove");
    assertEquals(pairOp.getPath(), "/elements/" + ENCODED_URL + "/design");
    assertNull(pairOp.getValue());

    InstitutionalMemoryPatchBuilder urlOnly = new InstitutionalMemoryPatchBuilder();
    urlOnly.removeLink(URL);
    GenericJsonPatch.PatchOp urlOp = urlOnly.getJsonPatch().getPatch().get(0);
    assertEquals(urlOp.getOp(), "remove");
    assertEquals(urlOp.getPath(), "/elements/" + ENCODED_URL);
    assertNull(urlOp.getValue());
  }

  @Test
  public void testReplaceLinksKeepsOtherUrlsAndDropsOtherDescriptionsForTheUrl() throws Exception {
    InstitutionalMemory existing =
        new InstitutionalMemory()
            .setElements(
                new InstitutionalMemoryMetadataArray(
                    link(URL, "old label"), link("https://example.org/b", "other")));
    InstitutionalMemoryPatchBuilder builder =
        new InstitutionalMemoryPatchBuilder()
            .urn(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,SampleTable,PROD)"))
            .replaceLinks(URL, "new label", UrnUtils.getUrn("urn:li:corpuser:datahub"));

    InstitutionalMemory result =
        GenericPatchTemplate.<InstitutionalMemory>builder()
            .genericJsonPatch(builder.getJsonPatch())
            .templateType(InstitutionalMemory.class)
            .templateDefault(
                new InstitutionalMemory().setElements(new InstitutionalMemoryMetadataArray()))
            .build()
            .applyPatch(existing);

    List<String> links =
        result.getElements().stream()
            .map(e -> e.getUrl().toString() + " " + e.getDescription())
            .toList();
    assertEquals(links.size(), 2, links.toString());
    assertTrue(links.contains(URL + " new label"), links.toString());
    assertTrue(links.contains("https://example.org/b other"), links.toString());
  }

  @Test
  public void testReplaceLinksRejectsDisallowedSchemes() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new InstitutionalMemoryPatchBuilder()
                .replaceLinks(
                    "git@github.com:my-org/my-repo.git",
                    "x",
                    UrnUtils.getUrn("urn:li:corpuser:datahub")));
  }

  private static InstitutionalMemoryMetadata link(String url, String description) {
    return new InstitutionalMemoryMetadata()
        .setUrl(new Url(url))
        .setDescription(description)
        .setCreateStamp(
            new AuditStamp().setTime(0L).setActor(UrnUtils.getUrn("urn:li:corpuser:jdoe")));
  }

  @Test
  public void testAddLinkRejectsDisallowedSchemes() {
    InstitutionalMemoryPatchBuilder builder = new InstitutionalMemoryPatchBuilder();
    assertThrows(
        IllegalArgumentException.class,
        () ->
            builder.addLink(
                "javascript:alert(1)", "x", UrnUtils.getUrn("urn:li:corpuser:datahub")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            builder.addLink("data:text/html,hi", "x", UrnUtils.getUrn("urn:li:corpuser:datahub")));
  }
}
