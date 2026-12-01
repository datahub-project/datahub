package com.linkedin.datahub.upgrade.system;

import static com.linkedin.datahub.upgrade.system.SnapshotRowsTest.HEAD_URN;
import static com.linkedin.datahub.upgrade.system.SnapshotRowsTest.MARKED_SNAPSHOT_URN;
import static com.linkedin.datahub.upgrade.system.SnapshotRowsTest.markerJson;
import static com.linkedin.datahub.upgrade.system.SnapshotRowsTest.row;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.upgrade.Upgrade;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeReport;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.ebean.PartitionedStream;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class SkipSnapshotsStepsTest {

  private static final Urn HEAD = UrnUtils.getUrn(HEAD_URN);
  private static final Urn SNAPSHOT = UrnUtils.getUrn(MARKED_SNAPSHOT_URN);

  private OperationContext opContext;
  private EntityService<?> entityService;
  private AspectDao aspectDao;
  private UpgradeContext upgradeContext;

  @BeforeMethod
  @SuppressWarnings("unchecked")
  public void setup() {
    opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    entityService = mock(EntityService.class);
    aspectDao = mock(AspectDao.class);
    final List<EbeanAspectV2> rows =
        List.of(row(HEAD_URN, "{}"), row(MARKED_SNAPSHOT_URN, markerJson()));
    when(aspectDao.streamAspectBatches(any(), any(), any()))
        .thenAnswer(
            inv -> {
              final Function<PartitionedStream<EbeanAspectV2>, Object> consumer =
                  inv.getArgument(2);
              return consumer.apply(
                  PartitionedStream.<EbeanAspectV2>builder().delegateStream(rows.stream()).build());
            });
    final Upgrade upgrade = mock(Upgrade.class);
    when(upgrade.getUpgradeResult(any(), any(Urn.class), any())).thenReturn(Optional.empty());
    upgradeContext = mock(UpgradeContext.class);
    when(upgradeContext.upgrade()).thenReturn(upgrade);
    when(upgradeContext.report()).thenReturn(mock(UpgradeReport.class));
    when(entityService.alwaysProduceMCLAsync(
            any(), any(), any(), any(), any(), any(), any(), any(), any(), any(), any()))
        .thenReturn(Pair.of(CompletableFuture.completedFuture(null), true));
  }

  private static class McpStep extends AbstractMCPStep {
    private final boolean skip;

    McpStep(OperationContext opContext, EntityService<?> es, AspectDao dao, Boolean skip) {
      super(opContext, es, dao, 10, 0, 100);
      this.skip = skip;
    }

    @Override
    protected boolean skipSnapshots() {
      return skip;
    }

    @Override
    protected List<String> getAspectNames() {
      return List.of("status");
    }

    @Override
    public String getUrnLike() {
      return null;
    }

    @Override
    public String id() {
      return "test-mcp-step";
    }
  }

  private static class McpDefaultStep extends McpStep {
    McpDefaultStep(OperationContext opContext, EntityService<?> es, AspectDao dao) {
      super(opContext, es, dao, true);
    }
  }

  private static class MclStep extends AbstractMCLStep {
    private final Boolean skip;

    MclStep(OperationContext opContext, EntityService<?> es, AspectDao dao, Boolean skip) {
      super(opContext, es, dao, 10, 0, 100);
      this.skip = skip;
    }

    @Override
    protected boolean skipSnapshots() {
      return skip == null ? super.skipSnapshots() : skip;
    }

    @Override
    protected String getAspectName() {
      return "status";
    }

    @Override
    protected String getUrnLike() {
      return null;
    }

    @Override
    public String id() {
      return "test-mcl-step";
    }
  }

  private List<Urn> ingestedUrns() {
    final ArgumentCaptor<AspectsBatch> captor = ArgumentCaptor.forClass(AspectsBatch.class);
    verify(entityService).ingestProposal(any(), captor.capture(), eq(true));
    return captor.getValue().getItems().stream().map(i -> i.getUrn()).collect(Collectors.toList());
  }

  private List<Urn> replayedUrns(int expected) {
    final ArgumentCaptor<Urn> captor = ArgumentCaptor.forClass(Urn.class);
    verify(entityService, org.mockito.Mockito.times(expected))
        .alwaysProduceMCLAsync(
            any(), captor.capture(), any(), any(), any(), any(), any(), any(), any(), any(), any());
    return captor.getAllValues();
  }

  @Test
  public void contentStepSkipsSnapshotsByDefault() {
    new McpDefaultStep(opContext, entityService, aspectDao).executable().apply(upgradeContext);

    assertEquals(ingestedUrns(), List.of(HEAD));
  }

  @Test
  public void contentStepOverrideKeepsSnapshots() {
    new McpStep(opContext, entityService, aspectDao, false).executable().apply(upgradeContext);

    assertEquals(ingestedUrns(), List.of(HEAD, SNAPSHOT));
  }

  @Test
  public void replayStepKeepsSnapshotsByDefault() {
    new MclStep(opContext, entityService, aspectDao, null).executable().apply(upgradeContext);

    assertEquals(replayedUrns(2), List.of(HEAD, SNAPSHOT));
  }

  @Test
  public void replayStepOverrideSkipsSnapshots() {
    new MclStep(opContext, entityService, aspectDao, true).executable().apply(upgradeContext);

    assertEquals(replayedUrns(1), List.of(HEAD));
    verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
  }
}
