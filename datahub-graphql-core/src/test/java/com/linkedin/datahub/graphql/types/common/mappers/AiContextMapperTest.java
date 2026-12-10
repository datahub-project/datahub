package com.linkedin.datahub.graphql.types.common.mappers;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;

import com.linkedin.common.AiContext;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringMap;
import java.util.Map;
import org.testng.annotations.Test;

public class AiContextMapperTest {

  @Test
  public void testMapNull() {
    assertNull(AiContextMapper.map(null, null));
  }

  @Test
  public void testMapAllFields() {
    AiContext pdl = new AiContext();
    pdl.setSynonyms(new StringArray("rev", "revenue_total"));
    pdl.setInstructions("Use this metric for financial reporting.");
    pdl.setExamples(new StringArray("Q1 revenue = 1000000"));
    pdl.setCustomInstructions("Always filter by fiscal year.");

    com.linkedin.datahub.graphql.generated.AiContext result = AiContextMapper.map(null, pdl);

    assertNotNull(result);
    assertEquals(result.getSynonyms().size(), 2);
    assertEquals(result.getSynonyms().get(0), "rev");
    assertEquals(result.getSynonyms().get(1), "revenue_total");
    assertEquals(result.getInstructions(), "Use this metric for financial reporting.");
    assertEquals(result.getExamples().size(), 1);
    assertEquals(result.getExamples().get(0), "Q1 revenue = 1000000");
    assertEquals(result.getCustomInstructions(), "Always filter by fiscal year.");
  }

  @Test
  public void testMapPartialFields() {
    AiContext pdl = new AiContext();
    pdl.setInstructions("Some guidance.");

    com.linkedin.datahub.graphql.generated.AiContext result = AiContextMapper.map(null, pdl);

    assertNotNull(result);
    assertNull(result.getSynonyms());
    assertEquals(result.getInstructions(), "Some guidance.");
    assertNull(result.getExamples());
    assertNull(result.getCustomInstructions());
  }

  @Test
  public void testMapAttribution() {
    AiContext pdl = new AiContext();
    pdl.setInstructions("Filter to active accounts.");
    pdl.setAttribution(
        new MetadataAttribution()
            .setTime(0L)
            .setActor(UrnUtils.getUrn("urn:li:corpuser:datahub"))
            .setSource(UrnUtils.getUrn("urn:li:dataContract:accounts"))
            .setSourceDetail(new StringMap(Map.of("contractVersion", "1.2.0"))));

    com.linkedin.datahub.graphql.generated.AiContext result = AiContextMapper.map(null, pdl);

    assertNotNull(result.getAttribution());
    assertEquals(result.getAttribution().getSource().getUrn(), "urn:li:dataContract:accounts");
    assertEquals(result.getAttribution().getActor().getUrn(), "urn:li:corpuser:datahub");
    assertEquals(result.getAttribution().getSourceDetail().get(0).getKey(), "contractVersion");
  }

  @Test
  public void testMapEmpty() {
    AiContext pdl = new AiContext();

    com.linkedin.datahub.graphql.generated.AiContext result = AiContextMapper.map(null, pdl);

    assertNotNull(result);
    assertNull(result.getSynonyms());
    assertNull(result.getInstructions());
    assertNull(result.getExamples());
    assertNull(result.getCustomInstructions());
    assertNull(result.getAttribution());
  }
}
