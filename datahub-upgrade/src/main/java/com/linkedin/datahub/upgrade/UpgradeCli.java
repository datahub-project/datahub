package com.linkedin.datahub.upgrade;

import com.linkedin.datahub.upgrade.cleanup.Cleanup;
import com.linkedin.datahub.upgrade.impl.DefaultUpgradeManager;
import com.linkedin.datahub.upgrade.loadindices.LoadIndices;
import com.linkedin.datahub.upgrade.removeunknownaspects.RemoveUnknownAspects;
import com.linkedin.datahub.upgrade.restorebackup.RestoreBackup;
import com.linkedin.datahub.upgrade.restoreindices.RestoreIndices;
import com.linkedin.datahub.upgrade.sqlsetup.SqlSetup;
import com.linkedin.datahub.upgrade.system.SystemUpdate;
import com.linkedin.datahub.upgrade.system.SystemUpdateBlocking;
import com.linkedin.datahub.upgrade.system.SystemUpdateNonBlocking;
import com.linkedin.datahub.upgrade.system.cron.SystemUpdateCron;
import com.linkedin.datahub.upgrade.system.elasticsearch.ReindexDebug;
import com.linkedin.datahub.upgrade.system.retired.PreUpgradeCleanupAnalysis;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.datahubproject.metadata.context.OperationContext;
import jakarta.inject.Named;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class UpgradeCli implements CommandLineRunner {

  private final UpgradeManager _upgradeManager = new DefaultUpgradeManager();

  @Autowired(required = false)
  @Named("sqlSetup")
  private SqlSetup sqlSetup;

  @Autowired(required = false)
  @Named("loadIndices")
  private LoadIndices loadIndices;

  @Autowired(required = false)
  @Named("restoreIndices")
  private RestoreIndices restoreIndices;

  @Autowired(required = false)
  @Named("restoreBackup")
  private RestoreBackup restoreBackup;

  @Autowired(required = false)
  @Named("removeUnknownAspects")
  private RemoveUnknownAspects removeUnknownAspects;

  @Autowired(required = false)
  @Named("systemUpdate")
  private SystemUpdate systemUpdate;

  @Autowired(required = false)
  @Named("systemUpdateBlocking")
  private SystemUpdateBlocking systemUpdateBlocking;

  @Autowired(required = false)
  @Named("systemUpdateNonBlocking")
  private SystemUpdateNonBlocking systemUpdateNonBlocking;

  @Autowired
  @Named("systemOperationContext")
  private OperationContext systemOperationContext;

  @Autowired(required = false)
  @Named("systemUpdateCron")
  private SystemUpdateCron systemUpdateCron;

  @Autowired(required = false)
  @Named("reindexDebug")
  private ReindexDebug reindexDebug;

  @Autowired(required = false)
  @Named("cleanup")
  private Cleanup cleanup;

  @Autowired(required = false)
  @Named("preUpgradeCleanupAnalysis")
  private PreUpgradeCleanupAnalysis preUpgradeCleanupAnalysis;

  @Override
  public void run(String... cmdLineArgs) {
    // Register upgrades with null checks and warnings
    if (restoreIndices != null) {
      _upgradeManager.register(restoreIndices);
    } else {
      log.info("RestoreIndices upgrade not available - bean not found");
    }

    if (restoreBackup != null) {
      _upgradeManager.register(restoreBackup);
    } else {
      log.info("RestoreBackup upgrade not available - bean not found");
    }

    if (removeUnknownAspects != null) {
      _upgradeManager.register(removeUnknownAspects);
    } else {
      log.info("RemoveUnknownAspects upgrade not available - bean not found");
    }

    if (sqlSetup != null) {
      _upgradeManager.register(sqlSetup);
    } else {
      log.info("SqlSetup upgrade not available - bean not found");
    }

    if (loadIndices != null) {
      _upgradeManager.register(loadIndices);
    } else {
      log.info("LoadIndices upgrade not available - bean not found");
    }

    if (systemUpdate != null) {
      _upgradeManager.register(systemUpdate);
    } else {
      log.info("SystemUpdate upgrade not available - bean not found");
    }

    if (systemUpdateBlocking != null) {
      _upgradeManager.register(systemUpdateBlocking);
    } else {
      log.info("SystemUpdateBlocking upgrade not available - bean not found");
    }

    if (systemUpdateNonBlocking != null) {
      _upgradeManager.register(systemUpdateNonBlocking);
    } else {
      log.info("SystemUpdateNonBlocking upgrade not available - bean not found");
    }

    if (systemUpdateCron != null) {
      _upgradeManager.register(systemUpdateCron);
    } else {
      log.info("SystemUpdateCron upgrade not available - bean not found");
    }

    if (reindexDebug != null) {
      _upgradeManager.register(reindexDebug);
    } else {
      log.info("ReindexDebug upgrade not available - bean not found");
    }

    if (cleanup != null) {
      _upgradeManager.register(cleanup);
    } else {
      log.info("Cleanup upgrade not available - bean not found");
    }

    if (preUpgradeCleanupAnalysis != null) {
      _upgradeManager.register(preUpgradeCleanupAnalysis);
    } else {
      log.info("PreUpgradeCleanupAnalysis upgrade not available - bean not found");
    }

    final UpgradeCliArgs args = UpgradeCliArgs.parse(cmdLineArgs);

    UpgradeResult result =
        _upgradeManager.execute(
            systemOperationContext, args.getUpgradeId().trim(), args.upgradeArgs());

    if (DataHubUpgradeState.FAILED.equals(result.result())) {
      System.exit(1);
    } else {
      System.exit(0);
    }
  }
}
