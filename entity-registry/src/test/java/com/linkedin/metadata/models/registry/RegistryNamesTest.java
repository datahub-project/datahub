package com.linkedin.metadata.models.registry;

import static org.testng.Assert.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.linkedin.metadata.models.registry.config.Entities;
import org.apache.maven.artifact.versioning.ComparableVersion;
import org.testng.annotations.Test;

public class RegistryNamesTest {

  private static final String PLUGIN_YAML =
      """
      id: plugin
      entities:
        - name: dataset
          keyAspect: datasetKey
          aspects:
            - oldAspect
      """;

  @Test
  public void testAttachedAspectsMatchWithoutRegardToCase() throws Exception {
    Entities file = new ObjectMapper(new YAMLFactory()).readValue(PLUGIN_YAML, Entities.class);
    RegistryNames names =
        RegistryNames.ofPluginFile("plugin", new ComparableVersion("0.0.1"), file);

    // Names are matched in any case, so a tombstone spelled OldAspect would conflict with this
    // file.
    assertTrue(names.attaches("dataset", "oldAspect"));
    assertTrue(names.attaches("DataSet", "OldAspect"));
    assertTrue(names.attaches("dataset", "DATASETKEY"));
    assertFalse(names.attaches("dataset", "status"));
    assertFalse(names.attaches("chart", "oldAspect"));
  }
}
