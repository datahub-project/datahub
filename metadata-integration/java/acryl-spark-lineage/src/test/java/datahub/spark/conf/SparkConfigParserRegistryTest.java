package datahub.spark.conf;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.typesafe.config.ConfigFactory;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SparkConfigParserRegistryTest {

  @Test
  void theRefreshIntervalDefaultsToFifteenMinutes() {
    assertEquals(
        15 * 60_000L, SparkConfigParser.getRegistryRefreshMillis(ConfigFactory.parseMap(Map.of())));
  }

  @Test
  void theRefreshIntervalIsSetInMinutesAndIsAtLeastOne() {
    assertEquals(
        5 * 60_000L,
        SparkConfigParser.getRegistryRefreshMillis(
            ConfigFactory.parseMap(
                Map.of(SparkConfigParser.DATASET_REGISTRY_REFRESH_MINUTES_KEY, "5"))));
    assertEquals(
        60_000L,
        SparkConfigParser.getRegistryRefreshMillis(
            ConfigFactory.parseMap(
                Map.of(SparkConfigParser.DATASET_REGISTRY_REFRESH_MINUTES_KEY, "0"))));
  }
}
