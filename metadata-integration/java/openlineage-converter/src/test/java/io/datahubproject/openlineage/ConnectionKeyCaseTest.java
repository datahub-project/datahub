package io.datahubproject.openlineage;

import static org.testng.Assert.assertTrue;

import com.linkedin.common.FabricType;
import com.linkedin.common.urn.DatasetUrn;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import io.datahubproject.openlineage.converter.OpenLineageToDataHub;
import io.datahubproject.openlineage.dataset.ConnectionInstanceDetail;
import io.openlineage.client.OpenLineage;
import java.net.URI;
import java.util.Map;
import java.util.Optional;
import org.testng.annotations.Test;

public class ConnectionKeyCaseTest {

  private static DatasetUrn urnFor(String namespace, boolean lowerCase) {
    DatahubOpenlineageConfig config =
        DatahubOpenlineageConfig.builder()
            .fabricType(FabricType.PROD)
            .lowerCaseDatasetUrns(lowerCase)
            .connectionInstanceMap(
                Map.of(
                    "postgres://My-Host:5432",
                    ConnectionInstanceDetail.builder()
                        .platformInstance(Optional.of("my_instance"))
                        .build()))
            .build();
    OpenLineage.InputDataset dataset =
        new OpenLineage(URI.create("https://example.com/producer"))
            .newInputDatasetBuilder()
            .namespace(namespace)
            .name("my_db.my_schema.events")
            .build();
    return OpenLineageToDataHub.convertOpenlineageDatasetToDatasetUrn(dataset, config)
        .orElseThrow();
  }

  @Test
  public void testMixedCaseConnectionKeyMatchesWhenUrnsAreLowercased() {
    DatasetUrn urn = urnFor("postgres://My-Host:5432", true);
    assertTrue(urn.toString().contains("my_instance"), urn.toString());
  }

  @Test
  public void testMixedCaseConnectionKeyStillMatchesExactlyWithoutLowercasing() {
    DatasetUrn urn = urnFor("postgres://My-Host:5432", false);
    assertTrue(urn.toString().contains("my_instance"), urn.toString());
  }
}
