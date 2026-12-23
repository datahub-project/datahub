package com.linkedin.metadata.aspect.plugins.hooks;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.datahub.test.TestEntityProfile;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.schema.annotation.PathSpecBasedSchemaAnnotationVisitor;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.models.registry.ConfigEntityRegistry;
import com.linkedin.mxe.SystemMetadata;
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

public class MCLSideEffectTest {
  public static String REGISTRY_FILE = "test-entity-registry-plugins-1.yml";

  @BeforeTest
  public void disableAssert() {
    PathSpecBasedSchemaAnnotationVisitor.class
        .getClassLoader()
        .setClassAssertionStatus(PathSpecBasedSchemaAnnotationVisitor.class.getName(), false);
  }

  @Test
  public void testCustomMCLSideEffect() {
    ConfigEntityRegistry configEntityRegistry =
        new ConfigEntityRegistry(
            TestEntityProfile.class.getClassLoader().getResourceAsStream(REGISTRY_FILE));

    List<MCLSideEffect> mclSideEffects =
        configEntityRegistry.getAllMCLSideEffects().stream()
            .filter(validator -> validator.shouldApply(ChangeType.UPSERT, "chart", "chartInfo"))
            .collect(Collectors.toList());

    assertEquals(
        mclSideEffects,
        List.of(
            new TestMCLSideEffect()
                .setConfig(
                    AspectPluginConfig.builder()
                        .className(
                            "com.linkedin.metadata.aspect.plugins.hooks.MCLSideEffectTest$TestMCLSideEffect")
                        .supportedOperations(List.of("UPSERT"))
                        .enabled(true)
                        .supportedEntityAspectNames(
                            List.of(
                                AspectPluginConfig.EntityAspectName.builder()
                                    .entityName("chart")
                                    .aspectName("chartInfo")
                                    .build()))
                        .build())));
  }

  @Test
  public void testSnapshotEventsReachOnlySideEffectsThatOptIn() {
    final AspectPluginConfig config =
        AspectPluginConfig.builder()
            .className(PassThroughMCLSideEffect.class.getName())
            .supportedOperations(List.of("UPSERT"))
            .enabled(true)
            .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
            .build();
    final Urn snapshotUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.tbl~v1,PROD)");
    final MCLItem snapshotEvent =
        mockItem(snapshotUrn, VersionSnapshotMarker.mark(new SystemMetadata(), snapshotUrn));
    final MCLItem liveEvent =
        mockItem(
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.tbl,PROD)"),
            new SystemMetadata());
    final List<MCLItem> batch = List.of(snapshotEvent, liveEvent);

    final MCLSideEffect inert = new PassThroughMCLSideEffect().setConfig(config);
    final MCLSideEffect optedIn = new OptedInMCLSideEffect().setConfig(config);

    assertEquals(
        inert.apply(batch, mock(RetrieverContext.class)).collect(Collectors.toList()),
        List.of(liveEvent));
    assertEquals(
        optedIn.apply(batch, mock(RetrieverContext.class)).collect(Collectors.toList()), batch);
  }

  private static MCLItem mockItem(Urn urn, SystemMetadata systemMetadata) {
    final MCLItem item = mock(MCLItem.class);
    when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(item.getUrn()).thenReturn(urn);
    when(item.getAspectName()).thenReturn("datasetKey");
    when(item.getSystemMetadata()).thenReturn(systemMetadata);
    return item;
  }

  /** Returns the events it was given, so a test sees which ones reached it. */
  @Getter
  @Setter
  @Accessors(chain = true)
  public static class PassThroughMCLSideEffect extends MCLSideEffect {
    public AspectPluginConfig config;

    @Override
    protected Stream<MCLItem> applyMCLSideEffect(
        @Nonnull Collection<MCLItem> batchItems, @Nonnull RetrieverContext retrieverContext) {
      return batchItems.stream();
    }
  }

  public static class OptedInMCLSideEffect extends PassThroughMCLSideEffect {
    @Override
    protected boolean appliesToVersionSnapshots() {
      return true;
    }
  }

  @Getter
  @Setter
  @Accessors(chain = true)
  public static class TestMCLSideEffect extends MCLSideEffect {
    public AspectPluginConfig config;

    @Override
    protected Stream<MCLItem> applyMCLSideEffect(
        @Nonnull Collection<MCLItem> batchItems, @Nonnull RetrieverContext retrieverContext) {
      return null;
    }
  }
}
