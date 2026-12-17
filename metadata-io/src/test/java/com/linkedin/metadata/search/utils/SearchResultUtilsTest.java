package com.linkedin.metadata.search.utils;

import static org.testng.Assert.assertEquals;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.data.template.StringMap;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

public class SearchResultUtilsTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Test
  public void requestedKeysReadTopLevelFieldsAndKeepNulls() {
    Map<String, Object> source = new HashMap<>();
    source.put("urn", "urn:li:domain:child");
    source.put("parentDomain", null);
    source.put("name", "Child");

    StringMap extra =
        SearchResultUtils.toExtraFields(MAPPER, source, List.of("urn", "parentDomain"));

    assertEquals(extra, Map.of("urn", "\"urn:li:domain:child\"", "parentDomain", "null"));
  }

  @Test
  public void requestedDottedKeyReadsTheNestedValue() {
    // The backend returns a requested nested path as nested objects, not as a dotted key.
    Map<String, Object> source =
        Map.of(
            "_aspects",
            Map.of(
                "domainProperties",
                Map.of("parentDomain", "urn:li:domain:root"),
                "domains",
                Map.of("domains", List.of("urn:li:domain:a", "urn:li:domain:b"))));

    StringMap extra =
        SearchResultUtils.toExtraFields(
            MAPPER,
            source,
            List.of("_aspects.domainProperties.parentDomain", "_aspects.domains.domains"));

    assertEquals(
        extra,
        Map.of(
            "_aspects.domainProperties.parentDomain",
            "\"urn:li:domain:root\"",
            "_aspects.domains.domains",
            "[\"urn:li:domain:a\",\"urn:li:domain:b\"]"));
  }

  @Test
  public void requestedKeysMissingFromTheSourceAreSkipped() {
    Map<String, Object> source = Map.of("_aspects", Map.of("domainProperties", "not an object"));

    StringMap extra =
        SearchResultUtils.toExtraFields(
            MAPPER,
            source,
            List.of(
                "parentDomain",
                "_aspects.domainProperties.parentDomain",
                "_aspects.glossaryNodeInfo.parentNode",
                "_aspects.",
                "_aspects..domainProperties"));

    assertEquals(extra, Map.of());
  }

  @Test
  public void nullAndBlankRequestedKeysAreSkipped() {
    Map<String, Object> source = Map.of("urn", "urn:li:domain:child");

    StringMap extra =
        SearchResultUtils.toExtraFields(MAPPER, source, Arrays.asList(null, "", " ", "urn"));

    assertEquals(extra, Map.of("urn", "\"urn:li:domain:child\""));
  }
}
