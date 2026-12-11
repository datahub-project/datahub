package com.linkedin.metadata.aspect.patch.template;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.GlossaryTermAssociation;
import com.linkedin.common.GlossaryTermAssociationArray;
import com.linkedin.common.GlossaryTerms;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.TagAssociation;
import com.linkedin.common.TagAssociationArray;
import com.linkedin.common.urn.GlossaryTermUrn;
import com.linkedin.common.urn.TagUrn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.patch.template.common.GenericPatchTemplate;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.testng.Assert;
import org.testng.annotations.Test;

public class GenericPatchTemplateTest {

  @Test
  public void testGlobalTagsWithAttribution() throws Exception {
    // Prepare initial GlobalTags
    GlobalTags initialTags = new GlobalTags();
    TagAssociationArray initialTagsArray = new TagAssociationArray();
    initialTags.setTags(initialTagsArray);

    // Prepare GenericJsonPatch with nested keys
    GenericJsonPatch.PatchOp patchOp1 = new GenericJsonPatch.PatchOp();
    patchOp1.setOp("add");
    patchOp1.setPath("/tags/urn:li:platformResource:source1/urn:li:tag:tag1");
    patchOp1.setValue(
        Map.of(
            "tag",
            "urn:li:tag:tag1",
            "attribution",
            Map.of(
                "source", "urn:li:platformResource:source1",
                "actor", "urn:li:corpuser:datahub",
                "time", 0)));

    GenericJsonPatch.PatchOp patchOp2 = new GenericJsonPatch.PatchOp();
    patchOp2.setOp("add");
    patchOp2.setPath("/tags/urn:li:platformResource:source2/urn:li:tag:tag2");
    patchOp2.setValue(
        Map.of(
            "tag",
            "urn:li:tag:tag2",
            "attribution",
            Map.of(
                "source", "urn:li:platformResource:source2",
                "actor", "urn:li:corpuser:datahub",
                "time", 0)));

    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder()
            .patch(List.of(patchOp1, patchOp2))
            .arrayPrimaryKeys(Map.of("tags", Arrays.asList("attribution" + "␟" + "source", "tag")))
            .build();

    // Create GenericPatchTemplate
    GenericPatchTemplate<GlobalTags> template =
        GenericPatchTemplate.<GlobalTags>builder()
            .genericJsonPatch(genericJsonPatch)
            .templateType(GlobalTags.class)
            .templateDefault(new GlobalTags())
            .build();

    // Apply patch
    GlobalTags patchedTags = template.applyPatch(initialTags);

    // Verify patch results
    Assert.assertNotNull(patchedTags);
    Assert.assertNotNull(patchedTags.getTags());
    Assert.assertEquals(patchedTags.getTags().size(), 2);

    // Create a map of tag to its attribution source for unordered comparison
    Map<String, String> tagToSourceMap =
        patchedTags.getTags().stream()
            .collect(
                Collectors.toMap(
                    tag -> tag.getTag().toString(),
                    tag ->
                        tag.getAttribution() != null
                            ? tag.getAttribution().getSource().toString()
                            : null));

    // Check specific tags exist with correct attribution
    Assert.assertTrue(tagToSourceMap.containsKey("urn:li:tag:tag1"));
    Assert.assertEquals(tagToSourceMap.get("urn:li:tag:tag1"), "urn:li:platformResource:source1");

    Assert.assertTrue(tagToSourceMap.containsKey("urn:li:tag:tag2"));
    Assert.assertEquals(tagToSourceMap.get("urn:li:tag:tag2"), "urn:li:platformResource:source2");
  }

  @Test
  public void testGlobalTagsWithAttributionNonAttributed() throws Exception {
    // Prepare initial GlobalTags
    GlobalTags initialTags = new GlobalTags();
    TagAssociationArray initialTagsArray =
        new TagAssociationArray(
            new TagAssociation().setTag(TagUrn.createFromString("urn:li:tag:existingTag")));
    initialTags.setTags(initialTagsArray);

    // Prepare GenericJsonPatch with nested keys
    GenericJsonPatch.PatchOp patchOp1 = new GenericJsonPatch.PatchOp();
    patchOp1.setOp("add");
    patchOp1.setPath("/tags/urn:li:platformResource:source1/urn:li:tag:tag1");
    patchOp1.setValue(
        Map.of(
            "tag",
            "urn:li:tag:tag1",
            "attribution",
            Map.of(
                "source", "urn:li:platformResource:source1",
                "actor", "urn:li:corpuser:datahub",
                "time", 0)));

    GenericJsonPatch.PatchOp patchOp2 = new GenericJsonPatch.PatchOp();
    patchOp2.setOp("add");
    patchOp2.setPath("/tags/urn:li:platformResource:source2/urn:li:tag:tag2");
    patchOp2.setValue(
        Map.of(
            "tag",
            "urn:li:tag:tag2",
            "attribution",
            Map.of(
                "source", "urn:li:platformResource:source2",
                "actor", "urn:li:corpuser:datahub",
                "time", 0)));

    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder()
            .patch(List.of(patchOp1, patchOp2))
            .arrayPrimaryKeys(Map.of("tags", Arrays.asList("attribution" + "␟" + "source", "tag")))
            .build();

    // Create GenericPatchTemplate
    GenericPatchTemplate<GlobalTags> template =
        GenericPatchTemplate.<GlobalTags>builder()
            .genericJsonPatch(genericJsonPatch)
            .templateType(GlobalTags.class)
            .templateDefault(new GlobalTags())
            .build();

    // Apply patch
    GlobalTags patchedTags = template.applyPatch(initialTags);

    // Verify patch results
    Assert.assertNotNull(patchedTags);
    Assert.assertNotNull(patchedTags.getTags());
    Assert.assertEquals(patchedTags.getTags().size(), 3);

    // Create a map of tag to its attribution source for unordered comparison
    Map<String, String> tagToSourceMap =
        patchedTags.getTags().stream()
            .collect(
                Collectors.toMap(
                    tag -> tag.getTag().toString(),
                    tag ->
                        tag.getAttribution() != null
                            ? tag.getAttribution().getSource().toString()
                            : ""));

    // Check existing tag
    Assert.assertTrue(tagToSourceMap.containsKey("urn:li:tag:existingTag"));
    Assert.assertEquals(tagToSourceMap.get("urn:li:tag:existingTag"), "");

    // Check added tags
    Assert.assertTrue(tagToSourceMap.containsKey("urn:li:tag:tag1"));
    Assert.assertEquals(tagToSourceMap.get("urn:li:tag:tag1"), "urn:li:platformResource:source1");

    Assert.assertTrue(tagToSourceMap.containsKey("urn:li:tag:tag2"));
    Assert.assertEquals(tagToSourceMap.get("urn:li:tag:tag2"), "urn:li:platformResource:source2");
  }

  @Test
  public void testGlobalTagsWithExistingAttributedTagAndNewUnattributedTag() throws Exception {
    // Prepare initial GlobalTags with an existing attributed tag
    GlobalTags initialTags = new GlobalTags();
    TagAssociation existingTag =
        new TagAssociation()
            .setTag(TagUrn.createFromString("urn:li:tag:existingTag"))
            .setAttribution(
                new MetadataAttribution()
                    .setSource(UrnUtils.getUrn("urn:li:platformResource:existingSource"))
                    .setActor(UrnUtils.getUrn("urn:li:corpuser:existingUser"))
                    .setTime(System.currentTimeMillis()));

    TagAssociationArray initialTagsArray = new TagAssociationArray(existingTag);
    initialTags.setTags(initialTagsArray);

    // Prepare GenericJsonPatch to add an unattributed tag
    GenericJsonPatch.PatchOp patchOp = new GenericJsonPatch.PatchOp();
    patchOp.setOp("add");
    patchOp.setPath("/tags//urn:li:tag:newTag");
    patchOp.setValue(
        Map.of(
            "tag", "urn:li:tag:newTag"
            // No attribution included
            ));

    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder()
            .patch(List.of(patchOp))
            .arrayPrimaryKeys(Map.of("tags", Arrays.asList("attribution" + "␟" + "source", "tag")))
            .build();

    // Create GenericPatchTemplate
    GenericPatchTemplate<GlobalTags> template =
        GenericPatchTemplate.<GlobalTags>builder()
            .genericJsonPatch(genericJsonPatch)
            .templateType(GlobalTags.class)
            .templateDefault(new GlobalTags())
            .build();

    // Apply patch
    GlobalTags patchedTags = template.applyPatch(initialTags);

    // Verify patch results
    Assert.assertNotNull(patchedTags);
    Assert.assertNotNull(patchedTags.getTags());
    Assert.assertEquals(patchedTags.getTags().size(), 2);

    // Create a map of tag to its attribution source for unordered comparison
    Map<String, String> tagToSourceMap =
        patchedTags.getTags().stream()
            .collect(
                Collectors.toMap(
                    tag -> tag.getTag().toString(),
                    tag ->
                        tag.getAttribution() != null
                            ? tag.getAttribution().getSource().toString()
                            : ""));

    // Check existing attributed tag
    Assert.assertTrue(tagToSourceMap.containsKey("urn:li:tag:existingTag"));
    Assert.assertEquals(
        tagToSourceMap.get("urn:li:tag:existingTag"), "urn:li:platformResource:existingSource");

    // Check new unattributed tag
    Assert.assertTrue(tagToSourceMap.containsKey("urn:li:tag:newTag"));
    Assert.assertEquals(tagToSourceMap.get("urn:li:tag:newTag"), "");
  }

  @Test
  public void testRecordTypedFlatKeyFieldIsNotReinjectedAsString() throws Exception {
    // Keying by the record-typed `attribution` field must not inject the scalar path segment into
    // it, which would produce a string where a record is expected and fail validation.
    GlobalTags initialTags = new GlobalTags();
    initialTags.setTags(new TagAssociationArray());

    GenericJsonPatch.PatchOp patchOp = new GenericJsonPatch.PatchOp();
    patchOp.setOp("add");
    patchOp.setPath("/tags/urn:li:platformResource:my-source/urn:li:tag:tag1");
    patchOp.setValue(Map.of("tag", "urn:li:tag:tag1"));

    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder()
            .patch(List.of(patchOp))
            .arrayPrimaryKeys(Map.of("tags", Arrays.asList("attribution", "source")))
            .build();

    GenericPatchTemplate<GlobalTags> template =
        GenericPatchTemplate.<GlobalTags>builder()
            .genericJsonPatch(genericJsonPatch)
            .templateType(GlobalTags.class)
            .templateDefault(new GlobalTags())
            .build();

    GlobalTags patchedTags = template.applyPatch(initialTags);

    Assert.assertNotNull(patchedTags.getTags());
    Assert.assertEquals(patchedTags.getTags().size(), 1);
    TagAssociation tag = patchedTags.getTags().get(0);
    Assert.assertEquals(tag.getTag().toString(), "urn:li:tag:tag1");
    Assert.assertNull(tag.getAttribution());
  }

  // Exact payload built by the Python HasTermsPatch.set_terms_for_source, with
  // remove_unattributed=True, for a source that reports terms a and b. The ingestion side depends
  // on the behaviour asserted below, and test_source_scoped_terms_patch.py checks it builds this.
  private static final String SOURCE_SCOPED_TERMS_PATCH =
      """
      {"arrayPrimaryKeys": {"terms": ["attribution\u241fsource", "urn"]}, "patch": [
        {"op": "remove", "path": "/terms//urn:li:glossaryTerm:a", "value": {}},
        {"op": "remove", "path": "/terms//urn:li:glossaryTerm:b", "value": {}},
        {"op": "add", "path": "/terms/urn:li:dataPlatform:dremio", "value": {
          "urn:li:glossaryTerm:a": {"urn": "urn:li:glossaryTerm:a", "attribution": {"time": 0,
            "actor": "urn:li:corpuser:datahub", "source": "urn:li:dataPlatform:dremio",
            "sourceDetail": {}}},
          "urn:li:glossaryTerm:b": {"urn": "urn:li:glossaryTerm:b", "attribution": {"time": 0,
            "actor": "urn:li:corpuser:datahub", "source": "urn:li:dataPlatform:dremio",
            "sourceDetail": {}}}}}]}
      """;

  @Test
  public void testSourceScopedTermsPatchReplacesOnlyThatSourcesTerms() throws Exception {
    GlossaryTerms initial = new GlossaryTerms();
    initial.setAuditStamp(
        new AuditStamp().setTime(0L).setActor(UrnUtils.getUrn("urn:li:corpuser:datahub")));
    initial.setTerms(
        new GlossaryTermAssociationArray(
            // Written by an earlier full-aspect write of the same source: no attribution.
            term("urn:li:glossaryTerm:a", null),
            // Added in the UI.
            term("urn:li:glossaryTerm:ui", null),
            term("urn:li:glossaryTerm:other", "urn:li:dataPlatform:dbt"),
            // No longer reported by the source.
            term("urn:li:glossaryTerm:stale", "urn:li:dataPlatform:dremio")));

    GenericPatchTemplate<GlossaryTerms> template =
        GenericPatchTemplate.<GlossaryTerms>builder()
            .genericJsonPatch(
                new ObjectMapper().readValue(SOURCE_SCOPED_TERMS_PATCH, GenericJsonPatch.class))
            .templateType(GlossaryTerms.class)
            .templateDefault(new GlossaryTerms())
            .build();

    GlossaryTerms patched = template.applyPatch(initial);

    Map<String, String> expected =
        Map.of(
            "urn:li:glossaryTerm:ui", "",
            "urn:li:glossaryTerm:other", "urn:li:dataPlatform:dbt",
            "urn:li:glossaryTerm:a", "urn:li:dataPlatform:dremio",
            "urn:li:glossaryTerm:b", "urn:li:dataPlatform:dremio");
    Assert.assertEquals(patched.getTerms().size(), expected.size());
    Assert.assertEquals(termsBySource(patched), expected);
    Assert.assertEquals(patched.getAuditStamp().getTime(), initial.getAuditStamp().getTime());
    Assert.assertEquals(patched.getAuditStamp().getActor(), initial.getAuditStamp().getActor());

    // Applying the same patch again changes nothing, so an unchanged run writes no new version.
    Assert.assertEquals(template.applyPatch(patched), patched);
  }

  @Test
  public void testSourceScopedTermsPatchOnEntityWithoutTerms() throws Exception {
    // A new entity has no unattributed group, so the patch removes entries that do not exist.
    GlossaryTerms initial = new GlossaryTerms();
    initial.setAuditStamp(
        new AuditStamp().setTime(0L).setActor(UrnUtils.getUrn("urn:li:corpuser:datahub")));
    initial.setTerms(new GlossaryTermAssociationArray());

    GlossaryTerms patched =
        GenericPatchTemplate.<GlossaryTerms>builder()
            .genericJsonPatch(
                new ObjectMapper().readValue(SOURCE_SCOPED_TERMS_PATCH, GenericJsonPatch.class))
            .templateType(GlossaryTerms.class)
            .templateDefault(new GlossaryTerms())
            .build()
            .applyPatch(initial);

    Assert.assertEquals(
        termsBySource(patched),
        Map.of(
            "urn:li:glossaryTerm:a", "urn:li:dataPlatform:dremio",
            "urn:li:glossaryTerm:b", "urn:li:dataPlatform:dremio"));
  }

  @Test
  public void testSourceScopedTermsPatchWithNoTermsClearsOnlyThatSource() throws Exception {
    GlossaryTerms initial = new GlossaryTerms();
    initial.setAuditStamp(
        new AuditStamp().setTime(0L).setActor(UrnUtils.getUrn("urn:li:corpuser:datahub")));
    initial.setTerms(
        new GlossaryTermAssociationArray(
            term("urn:li:glossaryTerm:ui", null),
            term("urn:li:glossaryTerm:other", "urn:li:dataPlatform:dbt"),
            term("urn:li:glossaryTerm:a", "urn:li:dataPlatform:dremio"),
            term("urn:li:glossaryTerm:b", "urn:li:dataPlatform:dremio")));

    // What the helper builds when the source reports no terms for the entity.
    String patch =
        """
        {"arrayPrimaryKeys": {"terms": ["attribution\u241fsource", "urn"]}, "patch": [
          {"op": "add", "path": "/terms/urn:li:dataPlatform:dremio", "value": {}}]}
        """;
    GlossaryTerms patched =
        GenericPatchTemplate.<GlossaryTerms>builder()
            .genericJsonPatch(new ObjectMapper().readValue(patch, GenericJsonPatch.class))
            .templateType(GlossaryTerms.class)
            .templateDefault(new GlossaryTerms())
            .build()
            .applyPatch(initial);

    Assert.assertEquals(
        termsBySource(patched),
        Map.of(
            "urn:li:glossaryTerm:ui", "", "urn:li:glossaryTerm:other", "urn:li:dataPlatform:dbt"));
  }

  private static GlossaryTermAssociation term(String urn, String source) throws Exception {
    GlossaryTermAssociation association =
        new GlossaryTermAssociation().setUrn(GlossaryTermUrn.createFromString(urn));
    if (source != null) {
      association.setAttribution(
          new MetadataAttribution()
              .setTime(0L)
              .setActor(UrnUtils.getUrn("urn:li:corpuser:datahub"))
              .setSource(UrnUtils.getUrn(source)));
    }
    return association;
  }

  private static Map<String, String> termsBySource(GlossaryTerms terms) {
    return terms.getTerms().stream()
        .collect(
            Collectors.toMap(
                t -> t.getUrn().toString(),
                t -> t.getAttribution() != null ? t.getAttribution().getSource().toString() : ""));
  }
}
