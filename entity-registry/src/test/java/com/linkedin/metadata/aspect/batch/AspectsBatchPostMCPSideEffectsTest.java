package com.linkedin.metadata.aspect.batch;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MCPSideEffect;
import com.linkedin.metadata.models.registry.EntityRegistry;
import java.util.Collection;
import java.util.List;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import org.testng.annotations.Test;

public class AspectsBatchPostMCPSideEffectsTest {

  private static final AspectPluginConfig CONFIG =
      AspectPluginConfig.builder()
          .className("test")
          .enabled(true)
          .supportedOperations(List.of("UPSERT"))
          .supportedEntityAspectNames(
              List.of(
                  AspectPluginConfig.EntityAspectName.builder()
                      .entityName("dataset")
                      .aspectName("status")
                      .build()))
          .build();

  @Test
  public void testAFailingHookIsSkippedAndTheOtherHooksStillProduceSideEffects() {
    MCPItem first = mock(MCPItem.class);
    MCPItem last = mock(MCPItem.class);

    List<MCPItem> sideEffects =
        AspectsBatch.applyPostMCPSideEffects(
                mock(OperationFingerprint.class),
                List.of(statusUpsert()),
                retrieverContextWith(
                    new Hook(() -> Stream.of(first)),
                    new Hook(
                        () -> {
                          throw new IllegalStateException("fails when called");
                        }),
                    // Lazy stream that fails only when drained.
                    new Hook(
                        () ->
                            Stream.of(1)
                                .map(
                                    i -> {
                                      throw new IllegalStateException("fails when consumed");
                                    })),
                    new Hook(() -> Stream.of(last))))
            .collect(Collectors.toList());

    assertEquals(sideEffects, List.of(first, last));
  }

  private static MCLItem statusUpsert() {
    MCLItem item = mock(MCLItem.class);
    when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(item.getUrn())
        .thenReturn(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)"));
    when(item.getAspectName()).thenReturn("status");
    return item;
  }

  private static RetrieverContext retrieverContextWith(MCPSideEffect... hooks) {
    EntityRegistry registry = mock(EntityRegistry.class);
    when(registry.getAllMCPSideEffects()).thenReturn(List.of(hooks));
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(registry);
    RetrieverContext retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);
    return retrieverContext;
  }

  private static final class Hook extends MCPSideEffect {
    private final Supplier<Stream<MCPItem>> result;

    private Hook(Supplier<Stream<MCPItem>> result) {
      this.result = result;
    }

    @Nonnull
    @Override
    public AspectPluginConfig getConfig() {
      return CONFIG;
    }

    @Override
    public Hook setConfig(@Nonnull AspectPluginConfig config) {
      return this;
    }

    @Override
    protected Stream<ChangeMCP> applyMCPSideEffect(
        @Nonnull OperationFingerprint operationContext,
        Collection<ChangeMCP> changeMCPS,
        @Nonnull RetrieverContext retrieverContext) {
      return Stream.empty();
    }

    @Override
    protected Stream<MCPItem> postMCPSideEffect(
        @Nonnull OperationFingerprint operationContext,
        Collection<MCLItem> mclItems,
        @Nonnull RetrieverContext retrieverContext) {
      return result.get();
    }
  }
}
