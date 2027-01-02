package com.linkedin.datahub.upgrade.config;

import static org.testng.Assert.assertEquals;

import com.linkedin.datahub.upgrade.UpgradeCliApplication;
import com.linkedin.datahub.upgrade.UpgradeCliApplicationTestConfiguration;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneHandler;
import com.linkedin.mxe.Topics;
import java.util.List;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.testng.annotations.Test;

/**
 * The SystemUpdateNonBlocking job's context picks up the primary-storage handler. Same setup as
 * {@code DatahubUpgradeNonBlockingTest}, so the two share one context.
 */
@ActiveProfiles({"upgrade", "test"})
@SpringBootTest(
    classes = {UpgradeCliApplication.class, UpgradeCliApplicationTestConfiguration.class},
    properties = {
      "BOOTSTRAP_SYSTEM_UPDATE_DATA_JOB_NODE_CLL_ENABLED=true",
      "METADATA_CHANGE_LOG_VERSIONED_TOPIC_NAME=" + Topics.METADATA_CHANGE_LOG_VERSIONED,
    },
    args = {"-u", "SystemUpdateNonBlocking"})
public class DeleteRetiredRowsConfigTest extends AbstractTestNGSpringContextTests {

  @Autowired private ObjectProvider<RetiredTombstoneHandler> handlers;

  @Test
  public void testRowsHandlerIsRegistered() {
    List<String> ids =
        handlers
            .orderedStream()
            .map(RetiredTombstoneHandler::id)
            .filter(DeleteRetiredRowsConfig.ROWS_HANDLER_ID::equals)
            .toList();

    assertEquals(ids, List.of(DeleteRetiredRowsConfig.ROWS_HANDLER_ID));
  }
}
