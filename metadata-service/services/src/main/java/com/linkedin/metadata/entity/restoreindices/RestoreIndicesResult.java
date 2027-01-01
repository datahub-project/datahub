package com.linkedin.metadata.entity.restoreindices;

import java.sql.Timestamp;
import javax.annotation.Nullable;
import lombok.Data;

@Data
public class RestoreIndicesResult {
  public int ignored = 0;
  public int rowsMigrated = 0;
  public long timeSqlQueryMs = 0;
  public long timeGetRowMs = 0;
  public long timeUrnMs = 0;
  public long timeEntityRegistryCheckMs = 0;
  public long aspectCheckMs = 0;
  public long createRecordMs = 0;
  public long sendMessageMs = 0;
  public long defaultAspectsCreated = 0;
  public String lastUrn = "";
  public String lastAspect = "";
  @Nullable public Timestamp lastCreatedOn;

  /** True when the batch threw while being processed, so callers can tell it from end-of-data. */
  public boolean failed = false;
}
