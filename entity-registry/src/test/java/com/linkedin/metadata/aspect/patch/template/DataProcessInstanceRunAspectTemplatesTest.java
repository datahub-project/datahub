package com.linkedin.metadata.aspect.patch.template;

import static com.linkedin.metadata.Constants.DATA_PROCESS_INSTANCE_INPUT_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATA_PROCESS_INSTANCE_OUTPUT_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATA_PROCESS_INSTANCE_RELATIONSHIPS_ASPECT_NAME;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.Edge;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.dataprocess.DataProcessInstanceInput;
import com.linkedin.dataprocess.DataProcessInstanceOutput;
import com.linkedin.dataprocess.DataProcessInstanceRelationships;
import com.linkedin.metadata.aspect.patch.builder.AbstractMultiFieldPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.DataProcessInstanceInputPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.DataProcessInstanceOutputPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.DataProcessInstanceRelationshipsPatchBuilder;
import com.linkedin.metadata.aspect.patch.template.dataprocess.DataProcessInstanceInputTemplate;
import com.linkedin.metadata.aspect.patch.template.dataprocess.DataProcessInstanceOutputTemplate;
import com.linkedin.metadata.aspect.patch.template.dataprocess.DataProcessInstanceRelationshipsTemplate;
import com.linkedin.metadata.models.registry.SnapshotEntityRegistry;
import jakarta.json.Json;
import jakarta.json.JsonPatch;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.testng.annotations.Test;

public class DataProcessInstanceRunAspectTemplatesTest {

  private static final Urn RUN_URN = UrnUtils.getUrn("urn:li:dataProcessInstance:my_run");
  private static final Urn EVENTS =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:postgres,my_db.my_schema.events,PROD)");
  private static final Urn ORDERS =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:postgres,my_db.my_schema.orders,PROD)");
  private static final Urn JOB =
      UrnUtils.getUrn("urn:li:dataJob:(urn:li:dataFlow:(airflow,my_flow,PROD),my_task)");
  private static final Urn PARENT_RUN = UrnUtils.getUrn("urn:li:dataProcessInstance:parent_run");

  private static JsonPatch toJsonPatch(AbstractMultiFieldPatchBuilder<?> builder) {
    String payload =
        builder.urn(RUN_URN).build().getAspect().getValue().asString(StandardCharsets.UTF_8);
    return Json.createPatch(Json.createReader(new StringReader(payload)).readArray());
  }

  @Test
  public void testTemplatesAreRegisteredInSnapshotEntityRegistry() {
    AspectTemplateEngine engine = new SnapshotEntityRegistry().getAspectTemplateEngine();
    assertTrue(
        engine.getDefaultTemplate(DATA_PROCESS_INSTANCE_INPUT_ASPECT_NAME)
            instanceof DataProcessInstanceInput);
    assertTrue(
        engine.getDefaultTemplate(DATA_PROCESS_INSTANCE_OUTPUT_ASPECT_NAME)
            instanceof DataProcessInstanceOutput);
    assertTrue(
        engine.getDefaultTemplate(DATA_PROCESS_INSTANCE_RELATIONSHIPS_ASPECT_NAME)
            instanceof DataProcessInstanceRelationships);
  }

  @Test
  public void testInputsAreAddedNotReplaced() throws Exception {
    DataProcessInstanceInputTemplate template = new DataProcessInstanceInputTemplate();
    DataProcessInstanceInput existing =
        new DataProcessInstanceInput().setInputs(new UrnArray(List.of(EVENTS)));

    DataProcessInstanceInput result =
        template.applyPatch(
            existing,
            toJsonPatch(
                new DataProcessInstanceInputPatchBuilder().addInput(ORDERS).addInput(EVENTS)));

    assertEquals(result.getInputs().size(), 2);
    assertTrue(result.getInputs().containsAll(List.of(EVENTS, ORDERS)));
  }

  @Test
  public void testOutputPatchCreatesAValidAspectAndRemoves() throws Exception {
    DataProcessInstanceOutputTemplate template = new DataProcessInstanceOutputTemplate();
    DataProcessInstanceOutput created =
        template.applyPatch(
            template.getDefault(),
            toJsonPatch(
                new DataProcessInstanceOutputPatchBuilder().addOutput(EVENTS).addOutput(ORDERS)));
    assertEquals(created.getOutputs().size(), 2);

    DataProcessInstanceOutput removed =
        template.applyPatch(
            created, toJsonPatch(new DataProcessInstanceOutputPatchBuilder().removeOutput(ORDERS)));
    assertEquals(removed.getOutputs(), new UrnArray(List.of(EVENTS)));
  }

  @Test
  public void testInputsAndInputEdgesAreMergedAndRemoved() throws Exception {
    DataProcessInstanceInputTemplate template = new DataProcessInstanceInputTemplate();
    DataProcessInstanceInput created =
        template.applyPatch(
            template.getDefault(),
            toJsonPatch(
                new DataProcessInstanceInputPatchBuilder()
                    .addInput(EVENTS)
                    .addInput(ORDERS)
                    .addInputEdge(EVENTS)));
    DataProcessInstanceInput merged =
        template.applyPatch(
            created, toJsonPatch(new DataProcessInstanceInputPatchBuilder().addInputEdge(ORDERS)));
    assertEquals(
        merged.getInputEdges().stream().map(Edge::getDestinationUrn).collect(Collectors.toSet()),
        Set.of(EVENTS, ORDERS));

    DataProcessInstanceInput removed =
        template.applyPatch(
            merged,
            toJsonPatch(
                new DataProcessInstanceInputPatchBuilder()
                    .removeInput(ORDERS)
                    .removeInputEdge(ORDERS)));
    assertEquals(removed.getInputs(), new UrnArray(List.of(EVENTS)));
    assertEquals(removed.getInputEdges().size(), 1);
    assertEquals(removed.getInputEdges().get(0).getDestinationUrn(), EVENTS);
  }

  @Test
  public void testOutputEdgesAreAddedAndRemoved() throws Exception {
    DataProcessInstanceOutputTemplate template = new DataProcessInstanceOutputTemplate();
    DataProcessInstanceOutput created =
        template.applyPatch(
            template.getDefault(),
            toJsonPatch(
                new DataProcessInstanceOutputPatchBuilder()
                    .addOutputEdge(EVENTS)
                    .addOutputEdge(ORDERS)));
    assertEquals(created.getOutputEdges().size(), 2);

    DataProcessInstanceOutput removed =
        template.applyPatch(
            created,
            toJsonPatch(new DataProcessInstanceOutputPatchBuilder().removeOutputEdge(EVENTS)));
    assertEquals(removed.getOutputEdges().size(), 1);
    assertEquals(removed.getOutputEdges().get(0).getDestinationUrn(), ORDERS);
  }

  @Test
  public void testSettingTheParentTemplateKeepsTheParentInstance() throws Exception {
    DataProcessInstanceRelationshipsTemplate template =
        new DataProcessInstanceRelationshipsTemplate();
    DataProcessInstanceRelationships withParent =
        template.applyPatch(
            template.getDefault(),
            toJsonPatch(
                new DataProcessInstanceRelationshipsPatchBuilder()
                    .setParentTemplate(JOB)
                    .setParentInstance(PARENT_RUN)));

    DataProcessInstanceRelationships result =
        template.applyPatch(
            withParent,
            toJsonPatch(new DataProcessInstanceRelationshipsPatchBuilder().setParentTemplate(JOB)));

    assertEquals(result.getParentTemplate(), JOB);
    assertEquals(result.getParentInstance(), PARENT_RUN);
    assertTrue(result.getUpstreamInstances().isEmpty());
  }
}
