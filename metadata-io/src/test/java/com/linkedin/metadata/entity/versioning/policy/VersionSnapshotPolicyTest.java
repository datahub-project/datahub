package com.linkedin.metadata.entity.versioning.policy;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.entity.versioning.SnapshotRule;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.versionset.EntitySnapshotPolicy;
import com.linkedin.versionset.GlobalSnapshotPolicy;
import com.linkedin.versionset.VersionSnapshotColumnPolicy;
import com.linkedin.versionset.VersionSnapshotPolicyInfo;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.Test;

public class VersionSnapshotPolicyTest {

  private static final EntityRegistry REGISTRY = TestOperationContexts.defaultEntityRegistry();

  private static VersionSnapshotPolicyInfo entity(EntitySnapshotPolicy policy) {
    return new VersionSnapshotPolicyInfo()
        .setPolicy(VersionSnapshotPolicyInfo.Policy.create(policy));
  }

  private static VersionSnapshotPolicyInfo global(GlobalSnapshotPolicy policy) {
    return new VersionSnapshotPolicyInfo()
        .setPolicy(VersionSnapshotPolicyInfo.Policy.create(policy));
  }

  @Test
  public void testRuleAddsTheImplicitRules() {
    SnapshotRule dataset =
        VersionSnapshotPolicy.rule(
            new EntitySnapshotPolicy()
                .setUrnKeyField("name")
                .setExcludedAspects(new StringArray(List.of("siblings")))
                .setWritableAspects(new StringArray(List.of("deprecation")))
                .setIncludedRelationships(new StringArray(List.of("DataProductContains")))
                .setColumns(
                    new VersionSnapshotColumnPolicy()
                        .setExcludedAspects(new StringArray(List.of("forms")))));

    assertEquals(dataset.urnKeyField(), "name");
    assertEquals(dataset.excludedAspects(), Set.of("siblings", "versionProperties", "status"));
    assertEquals(dataset.writableAspects(), Set.of("deprecation", "status"));
    assertEquals(dataset.includedRelationships(), Set.of("DataProductContains"));
    assertTrue(dataset.copiesColumns());
    assertEquals(dataset.columnExcludedAspects(), Set.of("forms", "status", "snapshotProperties"));

    SnapshotRule product =
        VersionSnapshotPolicy.rule(new EntitySnapshotPolicy().setUrnKeyField("id"));
    assertFalse(product.copiesColumns());
    assertNull(product.columnExcludedAspects());
  }

  @Test
  public void testChecksReportEveryProblemOfAnEntityPolicy() {
    List<String> errors =
        VersionSnapshotPolicyChecks.check(
            "dataset",
            entity(
                new EntitySnapshotPolicy()
                    .setUrnKeyField("platform")
                    .setExcludedAspects(new StringArray(List.of("noSuchAspect", "datasetKey")))
                    .setWritableAspects(new StringArray(List.of("versionProperties")))),
            REGISTRY);
    // platform is a URN; noSuchAspect is unknown; the key can't be excluded; versionProperties
    // can't be writable.
    assertEquals(
        errors.stream().map(e -> e.substring(0, e.indexOf(':'))).toList(),
        List.of("urnKeyField", "excludedAspects", "excludedAspects", "writableAspects"),
        errors.toString());
    assertTrue(errors.get(1).contains("noSuchAspect"), errors.toString());
    assertTrue(errors.get(2).contains("datasetKey"), errors.toString());

    assertEquals(
        VersionSnapshotPolicyChecks.check(
                "chart", entity(new EntitySnapshotPolicy().setUrnKeyField("chartId")), REGISTRY)
            .size(),
        1,
        "chart has no versionProperties");
    assertEquals(
        VersionSnapshotPolicyChecks.check(
                "noSuchType", entity(new EntitySnapshotPolicy().setUrnKeyField("id")), REGISTRY)
            .size(),
        1);
    assertEquals(
        VersionSnapshotPolicyChecks.check(
            "dataset", entity(new EntitySnapshotPolicy().setUrnKeyField("name")), REGISTRY),
        List.of());
  }

  @Test
  public void testIncludedRelationshipsMustBeCopiedNonLineageRelationships() {
    List<String> errors =
        VersionSnapshotPolicyChecks.check(
            "dataProduct",
            entity(
                new EntitySnapshotPolicy()
                    .setUrnKeyField("id")
                    .setIncludedRelationships(
                        new StringArray(List.of("VersionOf", "NoSuchRelationship")))),
            REGISTRY);
    assertEquals(errors.size(), 2, errors.toString());
    assertTrue(errors.get(0).contains("VersionOf"), errors.toString());
    assertTrue(errors.get(1).contains("NoSuchRelationship"), errors.toString());

    List<String> lineage =
        VersionSnapshotPolicyChecks.check(
            "dataset",
            entity(
                new EntitySnapshotPolicy()
                    .setUrnKeyField("name")
                    .setIncludedRelationships(new StringArray(List.of("DownstreamOf")))),
            REGISTRY);
    assertEquals(lineage.size(), 1, lineage.toString());
    assertTrue(lineage.get(0).contains("lineage"), lineage.toString());

    List<String> fromExcludedAspect =
        VersionSnapshotPolicyChecks.check(
            "dataProduct",
            entity(
                new EntitySnapshotPolicy()
                    .setUrnKeyField("id")
                    .setExcludedAspects(new StringArray(List.of("dataProductProperties")))
                    .setIncludedRelationships(new StringArray(List.of("DataProductContains")))),
            REGISTRY);
    assertEquals(fromExcludedAspect.size(), 1, "only copied aspects' relationships can be kept");

    assertEquals(
        VersionSnapshotPolicyChecks.check(
            "dataProduct",
            entity(
                new EntitySnapshotPolicy()
                    .setUrnKeyField("id")
                    .setIncludedRelationships(new StringArray(List.of("DataProductContains")))),
            REGISTRY),
        List.of());
  }

  @Test
  public void testChecksReportEveryProblemOfAColumnPolicy() {
    VersionSnapshotColumnPolicy badColumns =
        new VersionSnapshotColumnPolicy()
            .setExcludedAspects(new StringArray(List.of("noSuchAspect", "schemaFieldKey")));
    List<String> errors =
        VersionSnapshotPolicyChecks.check(
            "dataset",
            entity(new EntitySnapshotPolicy().setUrnKeyField("name").setColumns(badColumns)),
            REGISTRY);
    assertEquals(errors.size(), 2, errors.toString());
    assertTrue(errors.get(0).contains("noSuchAspect"), errors.toString());
    assertTrue(errors.get(1).contains("schemaFieldKey"), errors.toString());

    List<String> noSchema =
        VersionSnapshotPolicyChecks.check(
            "dataProduct",
            entity(
                new EntitySnapshotPolicy()
                    .setUrnKeyField("id")
                    .setColumns(new VersionSnapshotColumnPolicy())),
            REGISTRY);
    assertTrue(
        noSchema.stream().anyMatch(e -> e.startsWith("columns:")),
        "a type without schemaMetadata can't copy columns: " + noSchema);
  }

  @Test
  public void testIdMustSpellTheTypeExactly() {
    assertEquals(
        VersionSnapshotPolicyChecks.check(
                "Dataset", entity(new EntitySnapshotPolicy().setUrnKeyField("name")), REGISTRY)
            .size(),
        1,
        "the provider reads policies by the exact type name");
  }

  @Test
  public void testTheIdDecidesTheUnionMember() {
    assertEquals(
        VersionSnapshotPolicyChecks.check("global", global(new GlobalSnapshotPolicy()), REGISTRY),
        List.of());
    assertEquals(
        VersionSnapshotPolicyChecks.check("dataset", global(new GlobalSnapshotPolicy()), REGISTRY)
            .size(),
        1,
        "an entity type needs an entity policy");
    assertEquals(
        VersionSnapshotPolicyChecks.check(
                "global", entity(new EntitySnapshotPolicy().setUrnKeyField("name")), REGISTRY)
            .size(),
        1,
        "the global policy can't be an entity policy");
  }

  @Test
  public void testUnknownGlobalSettingsAreRejected() {
    assertEquals(
        VersionSnapshotPolicyChecks.check(
                "global",
                global(new GlobalSnapshotPolicy().setSettings(new StringMap(Map.of("x", "y")))),
                REGISTRY)
            .size(),
        1);
  }
}
