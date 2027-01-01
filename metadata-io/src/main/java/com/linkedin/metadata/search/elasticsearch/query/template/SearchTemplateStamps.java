package com.linkedin.metadata.search.elasticsearch.query.template;

import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.service.SearchTemplateWriteRules;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.search.template.SearchTemplateProperties;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nonnull;

/**
 * A caller who omits {@code apiVersion} stores contract version 1. {@code referencedTemplates} is
 * recomputed from the template's own references on every write, replacing what the writer sent, so
 * the index can find the templates that reference a template. Write time and actor stay on system
 * metadata.
 */
public final class SearchTemplateStamps {
  private SearchTemplateStamps() {}

  public static boolean apply(
      @Nonnull BatchItem item, @Nonnull SearchTemplateProperties properties) {
    boolean changed = false;
    if (!properties.hasApiVersion() || properties.getApiVersion() == null) {
      SearchTemplateCapabilities.stampApiVersion(properties);
      changed = true;
    }
    changed |= stampReferences(properties);
    if (changed
        && item instanceof MCPItem mcp
        && mcp.getMetadataChangeProposal() != null
        && mcp.getMetadataChangeProposal().getAspect() != null) {
      mcp.getMetadataChangeProposal().setAspect(GenericRecordUtils.serializeAspect(properties));
    }
    return changed;
  }

  /**
   * Sets {@code referencedTemplates} to the template's own references. True when it changed. The
   * schema migration that fills the field on stored templates uses it too.
   */
  public static boolean stampReferences(@Nonnull SearchTemplateProperties properties) {
    List<Urn> references = new ArrayList<>(SearchTemplateWriteRules.references(properties));
    if (references.isEmpty()) {
      if (!properties.hasReferencedTemplates()) {
        return false;
      }
      properties.removeReferencedTemplates();
      return true;
    }
    UrnArray stamped = new UrnArray(references);
    if (properties.hasReferencedTemplates()
        && stamped.equals(properties.getReferencedTemplates())) {
      return false;
    }
    properties.setReferencedTemplates(stamped);
    return true;
  }
}
