package com.linkedin.datahub.graphql.types.common.mappers;

import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.AiContext;
import java.util.ArrayList;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Maps {@link com.linkedin.common.AiContext} Pegasus records to the generated GraphQL {@link
 * AiContext}.
 */
public class AiContextMapper {

  private AiContextMapper() {}

  @Nullable
  public static AiContext map(@Nullable com.linkedin.common.AiContext pdl) {
    return map(null, pdl);
  }

  @Nullable
  public static AiContext map(
      @Nullable QueryContext context, @Nullable com.linkedin.common.AiContext pdl) {
    if (pdl == null) {
      return null;
    }

    AiContext result = new AiContext();

    if (pdl.hasSynonyms() && pdl.getSynonyms() != null) {
      result.setSynonyms(new ArrayList<>(pdl.getSynonyms()));
    }
    if (pdl.hasInstructions() && pdl.getInstructions() != null) {
      result.setInstructions(pdl.getInstructions());
    }
    if (pdl.hasExamples() && pdl.getExamples() != null) {
      result.setExamples(new ArrayList<>(pdl.getExamples()));
    }
    if (pdl.hasCustomInstructions() && pdl.getCustomInstructions() != null) {
      result.setCustomInstructions(pdl.getCustomInstructions());
    }
    if (pdl.hasAttribution() && pdl.getAttribution() != null) {
      result.setAttribution(MetadataAttributionMapper.map(context, pdl.getAttribution()));
    }

    return result;
  }

  @Nonnull
  public static AiContext mapNonNull(@Nonnull com.linkedin.common.AiContext pdl) {
    AiContext result = map(pdl);
    return result != null ? result : new AiContext();
  }
}
