package com.linkedin.metadata.aspect.patch.template;

import static com.linkedin.metadata.Constants.*;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.models.AspectSpec;
import jakarta.json.JsonPatch;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Holds connection between aspect specs and their templates and drives the generation from
 * templates
 */
public class AspectTemplateEngine {

  private final Map<String, Template<? extends RecordTemplate>> _aspectTemplateMap;

  public AspectTemplateEngine() {
    _aspectTemplateMap = new HashMap<>();
  }

  public AspectTemplateEngine(Map<String, Template<? extends RecordTemplate>> aspectTemplateMap) {
    _aspectTemplateMap = aspectTemplateMap;
  }

  @Nullable
  public RecordTemplate getDefaultTemplate(String aspectSpecName) {
    if (_aspectTemplateMap.containsKey(aspectSpecName)) {
      try {
        return _aspectTemplateMap.get(aspectSpecName).getDefault();
      } catch (UnsupportedOperationException e) {
        // Some templates intentionally do not provide a sensible default; signal absence.
        return null;
      }
    }
    return null;
  }

  public boolean hasTemplate(String aspectSpecName) {
    return _aspectTemplateMap.containsKey(aspectSpecName);
  }

  /** Whether the aspect's template applies a patch that names these array primary keys. */
  public boolean appliesArrayPrimaryKeys(
      String aspectSpecName, Map<String, List<String>> arrayPrimaryKeys) {
    Template<? extends RecordTemplate> template = _aspectTemplateMap.get(aspectSpecName);
    return template != null && template.appliesArrayPrimaryKeys(arrayPrimaryKeys);
  }

  /**
   * Applies a json patch to a record, optionally merging array fields as necessary
   *
   * @param recordTemplate original template to be updated
   * @param jsonPatch patch to apply
   * @param aspectSpec aspectSpec of the template
   * @return a {@link RecordTemplate} with the patch applied
   * @throws JsonProcessingException if there is an issue with processing the record template's json
   */
  @Nonnull
  public <T extends RecordTemplate> RecordTemplate applyPatch(
      RecordTemplate recordTemplate, JsonPatch jsonPatch, AspectSpec aspectSpec)
      throws JsonProcessingException {
    Template<T> template = getTemplate(aspectSpec);
    return template.applyPatch(recordTemplate, jsonPatch);
  }

  // Get around lack of generics on AspectSpec data template class
  private <T extends RecordTemplate> Template<T> getTemplate(AspectSpec aspectSpec) {
    return (Template<T>) _aspectTemplateMap.getOrDefault(aspectSpec.getName(), null);
  }
}
