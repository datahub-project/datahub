package com.linkedin.datahub.upgrade.config;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.system.FirstNonBlockingSystemUpgrade;
import com.linkedin.datahub.upgrade.system.NonBlockingSystemUpgrade;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex;
import com.linkedin.datahub.upgrade.system.retired.RelationshipFields;
import com.linkedin.datahub.upgrade.system.retired.RelationshipReferencePlace;
import com.linkedin.datahub.upgrade.system.retired.RetiredCleanupHistoryStore;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordLookup;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstone;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneCheck;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneRun;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneSource;
import com.linkedin.datahub.upgrade.system.retired.RolloutFinishedCheck;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.version.GitVersion;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;
import org.springframework.beans.factory.ObjectProvider;
import org.testng.annotations.Test;

public class DeleteRetiredEntitiesConfigTest {

  @Test
  public void testTheStepStillRunsWhenTheCleanupIsOffSoItCanReport() {
    assertEquals(upgrade(opContext -> List.of(), false).steps().size(), 1);
  }

  @Test
  public void testTheReleaseIsRecordedFirstWhetherOrNotTheCleanupIsOn() {
    NonBlockingSystemUpgrade record =
        new DeleteRetiredEntitiesConfig()
            .recordRetiredRelease(
                mock(RetiredCleanupHistoryStore.class), opContext -> List.of(), gitVersion());

    assertTrue(record instanceof FirstNonBlockingSystemUpgrade);
    assertEquals(record.steps().size(), 1);
  }

  @Test
  public void testTheTombstonesAreNotReadWhenTheJobStarts() {
    RetiredTombstoneSource failing =
        opContext -> {
          throw new IllegalStateException("registry unavailable");
        };

    assertEquals(upgrade(failing, true).steps().size(), 1);
  }

  @Test
  public void testOutOfRangeRolloutTimesDoNotStopTheJob() {
    assertNotNull(new DeleteRetiredEntitiesConfig().rolloutFinishedCheck(-1, false, 0, 0, ""));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testTheGraphLookupDoesNotLookOutsideTheSearchIndex() {
    DeleteRetiredEntitiesConfig config = new DeleteRetiredEntitiesConfig();
    ObjectProvider<RetiredRecordLookup> recordLookups = mock(ObjectProvider.class);
    when(recordLookups.orderedStream()).thenReturn(Stream.empty());
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            TestOperationContexts.systemContextNoSearchAuthorization(),
            "run-1",
            RetiredTombstone.ofEntityType("oldThing", false),
            false,
            Map.of(),
            () -> true);

    IncomingEdgeIndex index =
        config.retiredIncomingEdgeIndex(mock(GraphService.class), recordLookups);
    RelationshipFields fields =
        config.retiredRelationshipFields(
            TestOperationContexts.systemContextNoSearchAuthorization().getEntityRegistry());

    assertNotNull(config.graphEdgeReferenceLookup(index, fields).find(run).skipReason());
    RelationshipReferencePlace place =
        config.relationshipReferencePlace(index, fields, mock(AspectDao.class));
    assertNotNull(config.relationshipReferenceLookup(index, fields, place).find(run).skipReason());
    List<RetiredReferencePlace.AspectRef> candidates = new ArrayList<>();
    place.forEachCandidatePage(run, candidates::addAll);
    assertTrue(candidates.isEmpty());
  }

  @Test
  public void testFewerThanOneWriterMeansOne() {
    assertEquals(new DeleteRetiredEntitiesConfig().retiredWriterPool(0).getWriters(), 1);
  }

  @Test
  public void testTheRecordLookupsReadEdgesOnlyFromTheSearchIndex() {
    assertNull(DeleteRetiredEntitiesConfig.graphIndexSearch(mock(GraphService.class)));
    assertNotNull(
        DeleteRetiredEntitiesConfig.graphIndexSearch(mock(ElasticSearchGraphService.class)));
  }

  @SuppressWarnings("unchecked")
  private static NonBlockingSystemUpgrade upgrade(RetiredTombstoneSource source, boolean enabled) {
    ObjectProvider<RetiredTombstoneCheck> checks = mock(ObjectProvider.class);
    when(checks.orderedStream()).thenReturn(Stream.empty());
    ObjectProvider<RetiredTombstoneHandler> handlers = mock(ObjectProvider.class);
    when(handlers.orderedStream()).thenReturn(Stream.empty());
    return new DeleteRetiredEntitiesConfig()
        .deleteRetiredEntities(
            mock(EntityService.class),
            source,
            mock(RetiredCleanupHistoryStore.class),
            gitVersion(),
            checks,
            handlers,
            mock(RolloutFinishedCheck.class),
            enabled,
            "",
            "",
            "");
  }

  private static GitVersion gitVersion() {
    return new GitVersion("v1.2.3", "abc", Optional.empty());
  }
}
