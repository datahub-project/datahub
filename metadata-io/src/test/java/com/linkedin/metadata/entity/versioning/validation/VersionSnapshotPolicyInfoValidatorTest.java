package com.linkedin.metadata.entity.versioning.validation;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.versionset.EntitySnapshotPolicy;
import com.linkedin.versionset.GlobalSnapshotPolicy;
import com.linkedin.versionset.VersionSnapshotPolicyInfo;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class VersionSnapshotPolicyInfoValidatorTest {

  private static final EntityRegistry REGISTRY = TestOperationContexts.defaultEntityRegistry();
  private static final Urn DATASET_POLICY = UrnUtils.getUrn("urn:li:versionSnapshotPolicy:dataset");
  private static final Urn GLOBAL_POLICY = UrnUtils.getUrn("urn:li:versionSnapshotPolicy:global");

  private VersionSnapshotPolicyInfoValidator validator;
  private RetrieverContext retrieverContext;

  private static VersionSnapshotPolicyInfo entity(String urnKeyField) {
    return new VersionSnapshotPolicyInfo()
        .setPolicy(
            VersionSnapshotPolicyInfo.Policy.createWithEntityPolicy(
                new EntitySnapshotPolicy().setUrnKeyField(urnKeyField)));
  }

  private static VersionSnapshotPolicyInfo global() {
    return new VersionSnapshotPolicyInfo()
        .setPolicy(
            VersionSnapshotPolicyInfo.Policy.createWithGlobalPolicy(new GlobalSnapshotPolicy()));
  }

  @BeforeMethod
  public void setup() {
    validator =
        new VersionSnapshotPolicyInfoValidator()
            .setConfig(
                AspectPluginConfig.builder()
                    .className(VersionSnapshotPolicyInfoValidator.class.getName())
                    .enabled(true)
                    .supportedOperations(List.of("UPSERT"))
                    .supportedEntityAspectNames(
                        List.of(
                            AspectPluginConfig.EntityAspectName.builder()
                                .entityName("versionSnapshotPolicy")
                                .aspectName("versionSnapshotPolicyInfo")
                                .build()))
                    .build());
    final AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(REGISTRY);
    retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);
  }

  private static ChangeMCP write(Urn urn, VersionSnapshotPolicyInfo info) {
    final ChangeMCP change = mock(ChangeMCP.class);
    final EntitySpec spec = REGISTRY.getEntitySpec("versionSnapshotPolicy");
    when(change.getUrn()).thenReturn(urn);
    when(change.getAspectName()).thenReturn("versionSnapshotPolicyInfo");
    when(change.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(change.getEntitySpec()).thenReturn(spec);
    when(change.getAspect(VersionSnapshotPolicyInfo.class)).thenReturn(info);
    return change;
  }

  private long rejected(ChangeMCP... writes) {
    return validator
        .validatePreCommit(
            mock(OperationFingerprint.class), List.of(writes), retrieverContext, null)
        .count();
  }

  @Test
  public void testValidPoliciesAreAccepted() {
    assertEquals(
        rejected(write(DATASET_POLICY, entity("name")), write(GLOBAL_POLICY, global())), 0);
  }

  @Test
  public void testPolicyThatDoesNotFitItsKeyIsRejected() {
    assertEquals(rejected(write(DATASET_POLICY, global())), 1);
    assertEquals(rejected(write(GLOBAL_POLICY, entity("name"))), 1);
    assertEquals(
        rejected(write(UrnUtils.getUrn("urn:li:versionSnapshotPolicy:noSuchType"), entity("id"))),
        1);
  }

  @Test
  public void testPolicyThatDoesNotFitTheRegistryIsRejected() {
    assertEquals(rejected(write(DATASET_POLICY, entity("platform"))), 1);
  }
}
