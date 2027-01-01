package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.AspectRef;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Referrer;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Removal;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

public class StoredCandidatesTest {

  private static final String DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,a,PROD)";

  @Test
  public void testReadsFromPrimaryStorageAndLeavesWhatItCantDecide() {
    StoredRows rows = new StoredRows();
    rows.put(DATASET, "deprecation", "{}");
    AspectRef stored = new AspectRef(UrnUtils.getUrn(DATASET), "deprecation");
    AspectRef missing = new AspectRef(UrnUtils.getUrn(DATASET), "ownership");
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            GraphEdgeReferenceLookupTest.OP_CONTEXT.withReadPreference(ReadPreference.READ),
            "run-1",
            RetiredTombstone.ofEntityType("oldThing", false),
            false,
            Map.of(),
            () -> true);

    List<Referrer> referrers =
        StoredCandidates.resolve(
            run,
            rows.aspectDao,
            List.of(stored, missing, stored),
            candidate -> false,
            Set.of(),
            (candidate, spec, row, others) -> {
              throw new IllegalStateException("bad row");
            });

    assertEquals(referrers.size(), 1);
    assertEquals(referrers.get(0).aspect(), stored);
    assertEquals(referrers.get(0).removal(), Removal.LEAVE);
    ArgumentCaptor<OperationContext> read = ArgumentCaptor.forClass(OperationContext.class);
    verify(rows.aspectDao).batchGet(read.capture(), anySet(), eq(false));
    assertEquals(
        read.getValue().getPrimaryStorageContext().getReadPreference(), ReadPreference.PRIMARY);
  }
}
