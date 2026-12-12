package com.linkedin.datahub.graphql.resolvers.search.template;

import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.generated.SearchTemplate;
import com.linkedin.datahub.graphql.generated.SearchTemplateType;
import com.linkedin.metadata.service.SearchTemplateWriteRules;
import com.linkedin.search.template.SearchTemplateProperties;
import javax.annotation.Nonnull;

/** Maps a stored search template to the GraphQL object listed for choosing a View's template. */
public class SearchTemplateMapper {

  private SearchTemplateMapper() {}

  @Nonnull
  public static SearchTemplate map(@Nonnull Urn urn, @Nonnull SearchTemplateProperties properties) {
    final boolean system = SearchTemplateWriteRules.isSystem(urn, properties);
    final SearchTemplate result = new SearchTemplate();
    result.setUrn(urn.toString());
    result.setName(properties.getName());
    result.setDescription(properties.getDescription());
    result.setSystem(system);
    // System classification wins over the stored type, as in the write rules
    result.setType(
        !system && SearchTemplateWriteRules.isPersonal(properties)
            ? SearchTemplateType.PERSONAL
            : SearchTemplateType.GLOBAL);
    return result;
  }
}
