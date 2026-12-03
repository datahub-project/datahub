package com.linkedin.datahub.upgrade.impl;

import com.google.common.base.Throwables;
import com.linkedin.datahub.upgrade.UpgradeReport;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import lombok.extern.slf4j.Slf4j;

/** Steps can add lines from several threads (RestoreBackup reads backup files in parallel). */
@Slf4j
public class DefaultUpgradeReport implements UpgradeReport {

  private final List<String> reportLines = new ArrayList<>();

  @Override
  public void addLine(String line) {
    log.info(line);
    synchronized (reportLines) {
      reportLines.add(line);
    }
  }

  @Override
  public void addLine(String line, Exception e) {
    log.error(line, e);
    synchronized (reportLines) {
      reportLines.add(line + String.format(": %s", e));
      reportLines.add(
          String.format("Exception stack trace: %s", Throwables.getStackTraceAsString(e)));
    }
  }

  @Override
  public List<String> lines() {
    synchronized (reportLines) {
      return Collections.unmodifiableList(new ArrayList<>(reportLines));
    }
  }
}
