package com.linkedin.datahub.upgrade;

import java.util.List;

/** A human-readable record of upgrade progress + status. */
public interface UpgradeReport {

  /** Adds a new line to the upgrade report. */
  void addLine(String line);

  /** Adds a new line to the upgrade report with exception */
  void addLine(String line, Exception e);

  /** Retrieves a copy of the lines in the report so far. */
  List<String> lines();
}
