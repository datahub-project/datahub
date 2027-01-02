package com.linkedin.datahub.upgrade;

import static org.testng.Assert.assertEquals;

import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneHandler;
import com.linkedin.mxe.Topics;
import java.util.List;
import java.util.Set;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.testng.annotations.Test;

/** The search handlers reach the retired-entity cleanup of the non-blocking job, in order. */
@ActiveProfiles({"upgrade", "test"})
@SpringBootTest(
    classes = {UpgradeCliApplication.class, UpgradeCliApplicationTestConfiguration.class},
    properties = {
      "BOOTSTRAP_SYSTEM_UPDATE_DATA_JOB_NODE_CLL_ENABLED=true",
      "METADATA_CHANGE_LOG_VERSIONED_TOPIC_NAME=" + Topics.METADATA_CHANGE_LOG_VERSIONED,
    },
    args = {"-u", "SystemUpdateNonBlocking"})
public class DeleteRetiredEntitiesSearchWiringTest extends AbstractTestNGSpringContextTests {

  private static final Set<String> SEARCH_HANDLERS =
      Set.of(
          "deleteSearchDocuments",
          "clearSearchFields",
          "deleteGraphEdges",
          "deleteAspectGraphEdges",
          "clearGraphVia",
          "deleteSystemMetadata",
          "deleteAspectSystemMetadata",
          "dropIndices");

  @Autowired private ObjectProvider<RetiredTombstoneHandler> handlers;

  @Test
  public void testTheSearchHandlersRunInOrderWithIndicesLast() {
    List<String> ordered = handlers.orderedStream().map(RetiredTombstoneHandler::id).toList();

    assertEquals(
        ordered.stream().filter(SEARCH_HANDLERS::contains).toList(),
        List.of(
            "deleteSearchDocuments",
            "clearSearchFields",
            "deleteGraphEdges",
            "deleteAspectGraphEdges",
            "clearGraphVia",
            "deleteSystemMetadata",
            "deleteAspectSystemMetadata",
            "dropIndices"));
    assertEquals(ordered.get(ordered.size() - 1), "dropIndices");
  }
}
