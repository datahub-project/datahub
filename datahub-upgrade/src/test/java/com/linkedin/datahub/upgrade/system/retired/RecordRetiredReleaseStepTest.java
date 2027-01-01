package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.upgrade.DataHubUpgradeState;
import com.linkedin.upgrade.RetiredCleanupHistory;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.function.UnaryOperator;
import org.testng.annotations.Test;

public class RecordRetiredReleaseStepTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final RetiredTombstone CONSTRAINT =
      RetiredTombstone.ofEntityType("constraint", false);

  @Test
  public void testRecordsTheVersionWithItsTombstonesOnce() {
    InMemoryRetiredCleanupHistoryStore store = new InMemoryRetiredCleanupHistoryStore();
    RecordRetiredReleaseStep step =
        new RecordRetiredReleaseStep(store, opContext -> List.of(CONSTRAINT), "v1.2.3", () -> 42L);

    assertEquals(step.executable().apply(context()).result(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(step.executable().apply(context()).result(), DataHubUpgradeState.SUCCEEDED);

    RetiredCleanupHistory history = store.history();
    assertEquals(history.getReleases().size(), 1);
    assertEquals(history.getReleases().get(0).getVersion(), "v1.2.3");
    assertEquals(history.getReleases().get(0).getRelease(), "1.2");
    assertEquals(history.getReleases().get(0).getTombstones(), List.of("constraint"));
    assertEquals(history.getReleases().get(0).getRecordedAtMs(), 42L);
    assertTrue(step.isOptional());
  }

  @Test
  public void testAFailureIsReportedWithoutStoppingTheJob() {
    RetiredCleanupHistoryStore failing =
        new RetiredCleanupHistoryStore() {
          @Override
          public RetiredCleanupHistory read(OperationContext opContext) {
            throw new UnsupportedOperationException();
          }

          @Override
          public RetiredCleanupHistory update(
              OperationContext opContext, UnaryOperator<RetiredCleanupHistory> change) {
            throw new IllegalStateException("write failed");
          }
        };
    RecordRetiredReleaseStep step =
        new RecordRetiredReleaseStep(failing, opContext -> List.of(CONSTRAINT), "v1.2.3", () -> 0L);

    assertEquals(step.executable().apply(context()).result(), DataHubUpgradeState.FAILED);
    assertTrue(step.isOptional());
  }

  private static UpgradeContext context() {
    UpgradeContext context = mock(UpgradeContext.class);
    when(context.opContext()).thenReturn(OP_CONTEXT);
    return context;
  }
}
