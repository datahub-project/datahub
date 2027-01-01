package com.linkedin.metadata.entity.versioning.policy;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.metadata.entity.versioning.SnapshotRule;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.versionset.EntitySnapshotPolicy;
import com.linkedin.versionset.VersionSnapshotPolicyInfo;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.testng.annotations.Test;

public class VersionSnapshotPolicyProviderTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final Urn DATASET_POLICY = UrnUtils.getUrn("urn:li:versionSnapshotPolicy:dataset");

  private static VersionSnapshotPolicyDefaults shippedDefaults() {
    return new VersionSnapshotPolicyDefaults(
        new PathMatchingResourcePatternResolver(), "", OP_CONTEXT.getEntityRegistry());
  }

  private static VersionSnapshotPolicyProvider provider(
      Map<Urn, VersionSnapshotPolicyInfo> stored, VersionSnapshotPolicyDefaults defaults)
      throws Exception {
    SystemEntityClient client = mock(SystemEntityClient.class);
    Map<Urn, EntityResponse> responses = new HashMap<>();
    stored.forEach(
        (urn, info) ->
            responses.put(
                urn,
                new EntityResponse()
                    .setUrn(urn)
                    .setEntityName("versionSnapshotPolicy")
                    .setAspects(
                        new EnvelopedAspectMap(
                            Map.of(
                                "versionSnapshotPolicyInfo",
                                new EnvelopedAspect()
                                    .setName("versionSnapshotPolicyInfo")
                                    .setValue(new Aspect(info.data())))))));
    when(client.batchGetV2(any(), anySet(), anySet())).thenReturn(responses);
    return new VersionSnapshotPolicyProvider(() -> client, () -> OP_CONTEXT, defaults);
  }

  private static VersionSnapshotPolicyInfo entity(String urnKeyField, String... excluded) {
    return new VersionSnapshotPolicyInfo()
        .setPolicy(
            VersionSnapshotPolicyInfo.Policy.create(
                new EntitySnapshotPolicy()
                    .setUrnKeyField(urnKeyField)
                    .setExcludedAspects(new StringArray(List.of(excluded)))));
  }

  @Test
  public void testDefaultAppliesWhenNothingIsStored() throws Exception {
    SnapshotRule dataset = provider(Map.of(), shippedDefaults()).rule("dataset").get();

    assertEquals(dataset.urnKeyField(), "name");
    assertTrue(dataset.excludedAspects().contains("siblings"), "from the YAML default");
    assertTrue(dataset.copiesColumns());
  }

  @Test
  public void testStoredPolicyReplacesTheWholeDefault() throws Exception {
    SnapshotRule dataset =
        provider(Map.of(DATASET_POLICY, entity("name", "glossaryTerms")), shippedDefaults())
            .rule("dataset")
            .get();

    assertTrue(dataset.excludedAspects().contains("glossaryTerms"));
    assertFalse(dataset.excludedAspects().contains("siblings"), "the default list doesn't merge");
    assertFalse(dataset.copiesColumns(), "the default's columns don't merge either");
  }

  @Test
  public void testNoStoredPolicyAndNoDefaultIsNotSnapshottable() throws Exception {
    assertFalse(provider(Map.of(), shippedDefaults()).rule("chart").isPresent());
  }

  @Test
  public void testTypeOfARejectedPluginFileIsAnInvalidPolicyUnlessStored() throws Exception {
    Path plugins = Files.createTempDirectory("snapshot-policies");
    Files.writeString(
        plugins.resolve("bad.yaml"), "entities:\n  dataset:\n    urnKeyField: noSuchField\n");
    VersionSnapshotPolicyDefaults defaults =
        new VersionSnapshotPolicyDefaults(
            new PathMatchingResourcePatternResolver(),
            plugins.toString(),
            OP_CONTEXT.getEntityRegistry());

    VersionSnapshotException e =
        expectThrows(
            VersionSnapshotException.class, () -> provider(Map.of(), defaults).rule("dataset"));
    assertEquals(e.getCode(), VersionSnapshotException.Code.INVALID_SNAPSHOT_POLICY);
    assertTrue(e.getMessage().contains("bad.yaml"), e.getMessage());
    assertTrue(
        provider(Map.of(DATASET_POLICY, entity("name")), defaults).rule("dataset").isPresent(),
        "a stored policy still applies");
  }

  @Test
  public void testStoredPolicyThatNoLongerFitsTheRegistryFails() throws Exception {
    VersionSnapshotPolicyProvider provider =
        provider(Map.of(DATASET_POLICY, entity("noSuchField")), shippedDefaults());

    VersionSnapshotException e =
        expectThrows(VersionSnapshotException.class, () -> provider.rule("dataset"));
    assertEquals(e.getCode(), VersionSnapshotException.Code.INVALID_SNAPSHOT_POLICY);
  }
}
