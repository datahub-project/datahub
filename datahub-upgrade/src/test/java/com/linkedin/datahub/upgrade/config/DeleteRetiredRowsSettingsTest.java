package com.linkedin.datahub.upgrade.config;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.linkedin.datahub.upgrade.system.retired.RetiredTombstone;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneRun;
import com.linkedin.datahub.upgrade.system.retired.RetiredUrnRows;
import com.linkedin.datahub.upgrade.system.retired.RolloutFinishedCheck;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.testng.annotations.Test;

public class DeleteRetiredRowsSettingsTest {

  @Test
  public void testAnOutOfRangeBatchSizeIsCorrectedRatherThanFailingTheJob() {
    final List<Integer> limits = new ArrayList<>();
    final RetiredUrnRows rows =
        new RetiredUrnRows() {
          @Nonnull
          @Override
          public String store() {
            return "rows";
          }

          @Nonnull
          @Override
          public Optional<String> skipReason(
              @Nonnull OperationContext opContext, @Nonnull RetiredTombstone tombstone) {
            return Optional.empty();
          }

          @Nonnull
          @Override
          public OptionalLong count(
              @Nonnull OperationContext opContext, @Nonnull RetiredTombstone tombstone) {
            return OptionalLong.of(0);
          }

          @Nonnull
          @Override
          public List<String> listUrns(
              @Nonnull OperationContext opContext,
              @Nonnull RetiredTombstone tombstone,
              @Nullable String afterUrn,
              int limit) {
            limits.add(limit);
            return List.of();
          }

          @Override
          public int delete(
              @Nonnull OperationContext opContext,
              @Nonnull RetiredTombstone tombstone,
              @Nonnull List<String> urns) {
            return 0;
          }
        };
    final RolloutFinishedCheck rolloutFinishedCheck = mock(RolloutFinishedCheck.class);
    when(rolloutFinishedCheck.recheck(any())).thenReturn(Optional.empty());

    DeleteRetiredRowsConfig.handler("deleteRows", rows, rolloutFinishedCheck, 0)
        .handle(
            new RetiredTombstoneRun(
                TestOperationContexts.systemContextNoSearchAuthorization(),
                "run-1",
                RetiredTombstone.ofEntityType("foo", false),
                false,
                Map.of(),
                () -> true));

    assertEquals(limits, List.of(DeleteRetiredRowsConfig.DEFAULT_BATCH_SIZE));
  }
}
