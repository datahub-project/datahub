package io.datahubproject.openapi.openlineage.config;

import java.util.ArrayList;
import java.util.List;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "datahub.openlineage")
public class DatahubOpenlineageProperties {

  // Pipeline/Flow configuration
  private String pipelineName;
  private String orchestrator;
  private String env;
  // Full domain URNs (urn:li:domain:<id>). OpenLineage carries no domain facet, so domains for
  // events arriving on this endpoint can only be supplied here.
  private List<String> domains = new ArrayList<>();

  // Platform configuration
  private String platformInstance;
  private String commonDatasetPlatformInstance;
  private String commonDatasetEnv;
  private String platform;

  // Dataset path configuration
  private String filePartitionRegexpPattern;

  // Metadata ingestion configuration
  private boolean materializeDataset = true;
  private boolean includeSchemaMetadata = true;
  private boolean captureColumnLevelLineage = true;

  // Look up the platform instance of datasets this config maps to none in DataHub's platform
  // instance registry: the instance the upstream platform's own connector claimed.
  private boolean resolvePlatformInstancesFromRegistry = true;

  // Advanced configuration
  private boolean usePatch = false;
}
