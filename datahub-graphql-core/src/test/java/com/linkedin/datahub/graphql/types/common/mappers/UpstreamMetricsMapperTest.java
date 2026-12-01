package com.linkedin.datahub.graphql.types.common.mappers;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

import com.linkedin.common.Edge;
import com.linkedin.common.EdgeArray;
import com.linkedin.common.FieldUpstreamMetrics;
import com.linkedin.common.FieldUpstreamMetricsArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.generated.UpstreamMetrics;
import org.testng.annotations.Test;

public class UpstreamMetricsMapperTest {

  private static final Urn METRIC_URN =
      UrnUtils.getUrn("urn:li:metric:(urn:li:dataPlatform:dbt,analytics,revenue)");
  private static final String FIELD_URN =
      "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:dbt,analytics.orders,PROD),revenue)";

  @Test
  public void testMapNull() {
    assertNull(UpstreamMetricsMapper.map(null, null));
  }

  @Test
  public void testMapsMetricsAndFieldMetrics() {
    com.linkedin.common.UpstreamMetrics pdl =
        new com.linkedin.common.UpstreamMetrics()
            .setMetrics(new EdgeArray(new Edge().setDestinationUrn(METRIC_URN)))
            .setFieldMetrics(
                new FieldUpstreamMetricsArray(
                    new FieldUpstreamMetrics()
                        .setField(UrnUtils.getUrn(FIELD_URN))
                        .setMetrics(new EdgeArray(new Edge().setDestinationUrn(METRIC_URN)))));

    UpstreamMetrics result = UpstreamMetricsMapper.map(null, pdl);

    assertEquals(result.getMetrics().get(0).getDestination().getUrn(), METRIC_URN.toString());
    assertEquals(result.getFieldMetrics().size(), 1);
    assertEquals(result.getFieldMetrics().get(0).getField().getUrn(), FIELD_URN);
    assertEquals(result.getFieldMetrics().get(0).getField().getPath(), "revenue");
    assertEquals(
        result.getFieldMetrics().get(0).getMetrics().get(0).getDestination().getUrn(),
        METRIC_URN.toString());
  }

  @Test
  public void testFieldMetricsAbsentStaysNull() {
    com.linkedin.common.UpstreamMetrics pdl =
        new com.linkedin.common.UpstreamMetrics()
            .setMetrics(new EdgeArray(new Edge().setDestinationUrn(METRIC_URN)));

    assertNull(UpstreamMetricsMapper.map(null, pdl).getFieldMetrics());
  }
}
