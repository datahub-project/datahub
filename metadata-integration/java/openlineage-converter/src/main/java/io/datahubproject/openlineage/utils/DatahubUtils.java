package io.datahubproject.openlineage.utils;

import com.linkedin.common.FabricType;
import com.linkedin.common.urn.DataFlowUrn;
import com.linkedin.common.urn.DataJobUrn;
import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.DatasetUrn;
import datahub.event.MetadataChangeProposalWrapper;
import io.datahubproject.openlineage.dataset.DatahubJob;

public class DatahubUtils {
  private DatahubUtils() {}

  public static DataFlowUrn flowUrn(String platformId, String appName) {
    return new DataFlowUrn("spark", appName, platformId);
  }

  public static DataJobUrn jobUrn(DataFlowUrn flowUrn, String jobName) {
    return new DataJobUrn(flowUrn, jobName);
  }

  /** The dataset key, with the URN's environment as its origin. */
  public static MetadataChangeProposalWrapper generateDatasetMcp(DatasetUrn datasetUrn) {
    return DatahubJob.materializeDataset(datasetUrn);
  }

  public static DatasetUrn createDatasetUrn(
      String platform, String platformInstance, String name, FabricType fabricType) {
    String datasteName = platformInstance == null ? name : platformInstance + "." + name;
    return new DatasetUrn(new DataPlatformUrn(platform), datasteName, fabricType);
  }

  /**
   * @param env a FabricType value or the id of a registered customFabricType
   */
  public static DatasetUrn createDatasetUrn(
      String platform, String platformInstance, String name, String env) {
    String datasetName = platformInstance == null ? name : platformInstance + "." + name;
    return new DatasetUrn(new DataPlatformUrn(platform), datasetName, env);
  }
}
