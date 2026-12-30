package com.linkedin.metadata.aspect.plugins.hooks;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.datahub.context.OperationFingerprint;
import com.datahub.test.TestEntityProfile;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.schema.annotation.PathSpecBasedSchemaAnnotationVisitor;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.models.registry.ConfigEntityRegistry;
import com.linkedin.mxe.SystemMetadata;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;
import org.testng.annotations.BeforeTest;
import org.testng.annotations.Test;

public class MCPSideEffectTest {
  public static String REGISTRY_FILE = "test-entity-registry-plugins-1.yml";

  @BeforeTest
  public void disableAssert() {
    PathSpecBasedSchemaAnnotationVisitor.class
        .getClassLoader()
        .setClassAssertionStatus(PathSpecBasedSchemaAnnotationVisitor.class.getName(), false);
  }

  @Test
  public void testCustomMCPSideEffect() {
    ConfigEntityRegistry configEntityRegistry =
        new ConfigEntityRegistry(
            TestEntityProfile.class.getClassLoader().getResourceAsStream(REGISTRY_FILE));

    List<MCPSideEffect> mcpSideEffects =
        configEntityRegistry.getAllMCPSideEffects().stream()
            .filter(validator -> validator.shouldApply(ChangeType.UPSERT, "dataset", "datasetKey"))
            .collect(Collectors.toList());

    assertEquals(
        mcpSideEffects,
        List.of(
            new MCPSideEffectTest.TestMCPSideEffect()
                .setConfig(
                    AspectPluginConfig.builder()
                        .className(
                            "com.linkedin.metadata.aspect.plugins.hooks.MCPSideEffectTest$TestMCPSideEffect")
                        .supportedOperations(List.of("UPSERT"))
                        .enabled(true)
                        .supportedEntityAspectNames(
                            List.of(
                                AspectPluginConfig.EntityAspectName.builder()
                                    .entityName("dataset")
                                    .aspectName("datasetKey")
                                    .build()))
                        .build())));
  }

  @Test
  public void testSnapshotItemsReachOnlySideEffectsThatOptIn() {
    final AspectPluginConfig config =
        AspectPluginConfig.builder()
            .className(TestMCPSideEffect.class.getName())
            .supportedOperations(List.of("UPSERT"))
            .enabled(true)
            .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
            .build();
    final Urn snapshotUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.tbl~v1,PROD)");
    final ChangeMCP snapshotItem =
        mockItem(snapshotUrn, VersionSnapshotMarker.mark(new SystemMetadata(), snapshotUrn));
    final ChangeMCP liveItem =
        mockItem(
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.tbl,PROD)"),
            new SystemMetadata());
    final List<ChangeMCP> batch = List.of(snapshotItem, liveItem);

    final MCPSideEffect inert = new TestMCPSideEffect().setConfig(config);
    final MCPSideEffect optedIn = new OptedInMCPSideEffect().setConfig(config);

    assertEquals(
        inert
            .apply(mock(OperationFingerprint.class), batch, mock(RetrieverContext.class))
            .collect(Collectors.toList()),
        List.of(liveItem));
    assertEquals(
        optedIn
            .apply(mock(OperationFingerprint.class), batch, mock(RetrieverContext.class))
            .collect(Collectors.toList()),
        batch);
  }

  @Test
  public void testDeleteMarkedOnlyInPreviousSystemMetadataIsSkippedPostCommit() {
    final AspectPluginConfig config =
        AspectPluginConfig.builder()
            .className(PostCommitRecordingSideEffect.class.getName())
            .supportedOperations(List.of("DELETE"))
            .enabled(true)
            .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
            .build();
    final Urn snapshotUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.tbl~v1,PROD)");
    final MCLItem delete = mock(MCLItem.class);
    when(delete.getChangeType()).thenReturn(ChangeType.DELETE);
    when(delete.getUrn()).thenReturn(snapshotUrn);
    when(delete.getAspectName()).thenReturn("datasetKey");
    when(delete.getSystemMetadata()).thenReturn(new SystemMetadata());
    when(delete.getPreviousSystemMetadata())
        .thenReturn(VersionSnapshotMarker.mark(new SystemMetadata(), snapshotUrn));

    final PostCommitRecordingSideEffect sideEffect =
        new PostCommitRecordingSideEffect().setConfig(config);
    sideEffect.postApply(
        mock(OperationFingerprint.class), List.of(delete), mock(RetrieverContext.class));
    assertEquals(sideEffect.seen.size(), 0);
  }

  private static ChangeMCP mockItem(Urn urn, SystemMetadata systemMetadata) {
    final ChangeMCP item = mock(ChangeMCP.class);
    when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(item.getUrn()).thenReturn(urn);
    when(item.getAspectName()).thenReturn("datasetKey");
    when(item.getSystemMetadata()).thenReturn(systemMetadata);
    return item;
  }

  public static class OptedInMCPSideEffect extends TestMCPSideEffect {
    @Override
    protected boolean appliesToVersionSnapshots() {
      return true;
    }
  }

  @Getter
  @Setter
  @Accessors(chain = true)
  public static class PostCommitRecordingSideEffect extends MCPSideEffect {
    public AspectPluginConfig config;
    final List<MCLItem> seen = new ArrayList<>();

    @Override
    protected Stream<ChangeMCP> applyMCPSideEffect(
        @Nonnull OperationFingerprint operationContext,
        Collection<ChangeMCP> changeMCPS,
        @Nonnull RetrieverContext retrieverContext) {
      return Stream.of();
    }

    @Override
    protected Stream<MCPItem> postMCPSideEffect(
        @Nonnull OperationFingerprint operationContext,
        Collection<MCLItem> mclItems,
        @Nonnull RetrieverContext retrieverContext) {
      seen.addAll(mclItems);
      return Stream.of();
    }
  }

  @Getter
  @Setter
  @Accessors(chain = true)
  public static class TestMCPSideEffect extends MCPSideEffect {

    public AspectPluginConfig config;

    @Override
    protected Stream<ChangeMCP> applyMCPSideEffect(
        @Nonnull OperationFingerprint operationContext,
        Collection<ChangeMCP> changeMCPS,
        @Nonnull RetrieverContext retrieverContext) {
      return changeMCPS.stream();
    }

    @Override
    protected Stream<MCPItem> postMCPSideEffect(
        @Nonnull OperationFingerprint operationContext,
        Collection<MCLItem> mclItems,
        @Nonnull RetrieverContext retrieverContext) {
      return Stream.of();
    }
  }
}
