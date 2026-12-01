package com.linkedin.datahub.graphql.types.common.mappers;

import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.FieldUpstreamMetrics;
import com.linkedin.datahub.graphql.generated.SchemaFieldRef;
import com.linkedin.datahub.graphql.generated.UpstreamMetrics;
import java.util.List;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

/** Maps the {@code upstreamMetrics} aspect to the generated GraphQL {@link UpstreamMetrics}. */
public class UpstreamMetricsMapper {

  private UpstreamMetricsMapper() {}

  @Nullable
  public static UpstreamMetrics map(
      @Nullable QueryContext context, @Nullable com.linkedin.common.UpstreamMetrics pdl) {
    if (pdl == null) {
      return null;
    }
    UpstreamMetrics result = new UpstreamMetrics();
    if (pdl.hasMetrics() && pdl.getMetrics() != null) {
      result.setMetrics(EdgeMapper.mapList(context, pdl.getMetrics()));
    }
    if (pdl.hasFieldMetrics() && pdl.getFieldMetrics() != null) {
      result.setFieldMetrics(mapFieldMetrics(context, pdl.getFieldMetrics()));
    }
    return result;
  }

  private static List<FieldUpstreamMetrics> mapFieldMetrics(
      @Nullable QueryContext context, List<com.linkedin.common.FieldUpstreamMetrics> pdl) {
    return pdl.stream()
        .map(
            fieldMetrics -> {
              FieldUpstreamMetrics result = new FieldUpstreamMetrics();
              result.setField(mapField(fieldMetrics.getField()));
              result.setMetrics(EdgeMapper.mapList(context, fieldMetrics.getMetrics()));
              return result;
            })
        .collect(Collectors.toList());
  }

  private static SchemaFieldRef mapField(Urn fieldUrn) {
    // schemaField key parts are (parent urn, field path), as FineGrainedLineagesMapper reads them.
    return new SchemaFieldRef(fieldUrn.toString(), fieldUrn.getEntityKey().get(1));
  }
}
