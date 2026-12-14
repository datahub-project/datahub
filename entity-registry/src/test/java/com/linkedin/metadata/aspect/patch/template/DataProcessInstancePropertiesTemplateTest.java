package com.linkedin.metadata.aspect.patch.template;

import static com.linkedin.metadata.Constants.DATA_PROCESS_INSTANCE_PROPERTIES_ASPECT_NAME;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.dataprocess.DataProcessInstanceProperties;
import com.linkedin.dataprocess.DataProcessType;
import com.linkedin.metadata.aspect.patch.builder.DataProcessInstancePropertiesPatchBuilder;
import com.linkedin.metadata.aspect.patch.template.dataprocess.DataProcessInstancePropertiesTemplate;
import com.linkedin.metadata.models.registry.SnapshotEntityRegistry;
import jakarta.json.Json;
import jakarta.json.JsonPatch;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.testng.annotations.Test;

public class DataProcessInstancePropertiesTemplateTest {

  private static final Urn RUN_URN = UrnUtils.getUrn("urn:li:dataProcessInstance:my_run");
  private static final Urn ACTOR = UrnUtils.getUrn("urn:li:corpuser:datahub");

  private final DataProcessInstancePropertiesTemplate template =
      new DataProcessInstancePropertiesTemplate();

  private static JsonPatch toJsonPatch(DataProcessInstancePropertiesPatchBuilder builder) {
    String payload =
        builder.urn(RUN_URN).build().getAspect().getValue().asString(StandardCharsets.UTF_8);
    return Json.createPatch(Json.createReader(new StringReader(payload)).readArray());
  }

  private static DataProcessInstancePropertiesPatchBuilder runPatch(String name, long time) {
    return new DataProcessInstancePropertiesPatchBuilder()
        .setName(name)
        .setCreated(new AuditStamp().setTime(time).setActor(ACTOR));
  }

  @Test
  public void testTemplateIsRegisteredInSnapshotEntityRegistry() {
    RecordTemplate defaultTemplate =
        new SnapshotEntityRegistry()
            .getAspectTemplateEngine()
            .getDefaultTemplate(DATA_PROCESS_INSTANCE_PROPERTIES_ASPECT_NAME);
    assertTrue(defaultTemplate instanceof DataProcessInstanceProperties);
  }

  @Test
  public void testPatchCreatesAValidAspectWhenNoneExists() throws Exception {
    DataProcessInstanceProperties result =
        template.applyPatch(
            template.getDefault(),
            toJsonPatch(
                runPatch("my_run", 1000L)
                    .setType(DataProcessType.BATCH_AD_HOC)
                    .setExternalUrl("https://example.com/runs/1")
                    .addCustomProperty("state", "START")));

    assertEquals(result.getName(), "my_run");
    assertEquals(result.getCreated().getTime().longValue(), 1000L);
    assertEquals(result.getCreated().getActor(), ACTOR);
    assertEquals(result.getType(), DataProcessType.BATCH_AD_HOC);
    assertEquals(result.getExternalUrl().toString(), "https://example.com/runs/1");
    assertEquals(result.getCustomProperties().get("state"), "START");
  }

  @Test
  public void testCustomPropertiesAreMergedNotReplaced() throws Exception {
    DataProcessInstanceProperties existing =
        new DataProcessInstanceProperties()
            .setName("my_run")
            .setCreated(new AuditStamp().setTime(1000L).setActor(ACTOR))
            .setCustomProperties(
                new StringMap(Map.of("nominalStartTime", "2024-03-01T00:00Z", "state", "START")));

    DataProcessInstanceProperties result =
        template.applyPatch(
            existing,
            toJsonPatch(runPatch("my_run", 2000L).addCustomProperty("state", "COMPLETE")));

    assertEquals(result.getCustomProperties().get("nominalStartTime"), "2024-03-01T00:00Z");
    assertEquals(result.getCustomProperties().get("state"), "COMPLETE");
    assertEquals(result.getCreated().getTime().longValue(), 2000L);
  }

  @Test
  public void testRemoveCustomPropertyKeepsTheOthers() throws Exception {
    DataProcessInstanceProperties existing =
        new DataProcessInstanceProperties()
            .setName("my_run")
            .setCreated(new AuditStamp().setTime(1000L).setActor(ACTOR))
            .setCustomProperties(
                new StringMap(Map.of("nominalStartTime", "2024-03-01T00:00Z", "state", "START")));

    DataProcessInstanceProperties result =
        template.applyPatch(
            existing,
            toJsonPatch(
                new DataProcessInstancePropertiesPatchBuilder().removeCustomProperty("state")));

    assertEquals(
        result.getCustomProperties(),
        new StringMap(Map.of("nominalStartTime", "2024-03-01T00:00Z")));
  }
}
