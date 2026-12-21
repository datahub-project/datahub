package datahub.spark.conf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SparkConfigParserEnvTest {

  private static DatahubOpenlineageConfig parse(Map<String, String> settings) {
    Config config = ConfigFactory.parseMap(settings);
    return SparkConfigParser.sparkConfigToDatahubOpenlineageConf(config, null, null);
  }

  @Test
  void aValidEnvIsExplicit() {
    DatahubOpenlineageConfig parsed = parse(Map.of(SparkConfigParser.DATASET_ENV_KEY, "DEV"));

    assertEquals("DEV", parsed.getEnv());
    assertTrue(parsed.isEnvExplicit());
  }

  @Test
  void anEnvThatFallsBackToProdIsNotExplicit() {
    DatahubOpenlineageConfig parsed =
        parse(Map.of(SparkConfigParser.DATASET_ENV_KEY, "not-an-env"));

    // The PROD fallback is a default, not the user's choice, so a claim's env may win.
    assertEquals("PROD", parsed.getEnv());
    assertFalse(parsed.isEnvExplicit());
  }
}
