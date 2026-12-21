package datahub.spark.conf;

import com.typesafe.config.Config;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry;
import java.util.Arrays;
import java.util.LinkedList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Builder;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;

@Getter
@Builder
@Setter
@Slf4j
public class SparkLineageConf {
  private static final AtomicBoolean NON_REST_LOGGED = new AtomicBoolean();

  final DatahubOpenlineageConfig openLineageConf;
  @Builder.Default final boolean coalesceEnabled = true;
  @Builder.Default final boolean emitCoalescePeriodically = false;
  @Builder.Default final boolean logMcps = true;
  final SparkAppContext sparkAppContext;
  final DatahubEmitterConfig datahubEmitterConfig;
  @Builder.Default final List<String> tags = new LinkedList<>();

  @Builder.Default final List<String> domains = new LinkedList<>();

  public static SparkLineageConf toSparkLineageConf(
      Config sparkConfig,
      SparkAppContext sparkAppContext,
      DatahubEmitterConfig datahubEmitterConfig) {
    SparkLineageConfBuilder builder = SparkLineageConf.builder();
    // The registry snapshot is served by GMS, so only a REST emitter knows where to read it.
    PlatformInstanceRegistry registry = null;
    if (SparkConfigParser.isResolvePlatformInstancesFromRegistry(sparkConfig)) {
      if (datahubEmitterConfig instanceof RestDatahubEmitterConfig rest) {
        try {
          registry =
              PlatformInstanceRegistryLoader.load(
                  rest.getRestEmitterConfig(),
                  SparkConfigParser.getRegistryRefreshMillis(sparkConfig));
        } catch (RuntimeException | Error e) {
          // The registry only improves URNs; the job's lineage must not depend on it. Only the
          // type is logged: the message can carry the server URL, which may hold credentials.
          log.warn(
              "Could not set up the platform instance registry ({}); continuing without it",
              e.getClass().getName());
        }
      } else if (datahubEmitterConfig != null && NON_REST_LOGGED.compareAndSet(false, true)) {
        log.info(
            "The platform instance registry needs the REST emitter; the {} emitter does not"
                + " resolve platform instances from it",
            datahubEmitterConfig.getClass().getSimpleName());
      }
    }
    DatahubOpenlineageConfig datahubOpenlineageConfig =
        SparkConfigParser.sparkConfigToDatahubOpenlineageConf(
            sparkConfig, sparkAppContext, registry);
    builder.openLineageConf(datahubOpenlineageConfig);
    builder.coalesceEnabled(SparkConfigParser.isCoalesceEnabled(sparkConfig));
    builder.logMcps(SparkConfigParser.isLogMcps(sparkConfig));
    if (SparkConfigParser.getTags(sparkConfig) != null) {
      builder.tags(Arrays.asList(Objects.requireNonNull(SparkConfigParser.getTags(sparkConfig))));
    }

    if (SparkConfigParser.getDomains(sparkConfig) != null) {
      builder.domains(
          Arrays.asList(Objects.requireNonNull(SparkConfigParser.getDomains(sparkConfig))));
    }

    builder.emitCoalescePeriodically(SparkConfigParser.isEmitCoalescePeriodically(sparkConfig));
    if (sparkAppContext != null) {
      builder.sparkAppContext(sparkAppContext);
    }

    if (datahubEmitterConfig != null) {
      builder.datahubEmitterConfig = datahubEmitterConfig;
    }
    return builder.build();
  }
}
