package com.linkedin.metadata.entity.versioning.snapshot;

import static org.testng.Assert.assertEquals;

import com.linkedin.common.Ownership;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.dataset.UpstreamLineage;
import com.linkedin.domain.Domains;
import com.linkedin.structured.StructuredProperties;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.Test;

public class UrnReferenceRewriterTest {

  private static final String LIVE = "urn:li:dataset:(urn:li:dataPlatform:hive,db.a,PROD)";
  private static final String SNAPSHOT = "urn:li:dataset:(urn:li:dataPlatform:hive,db.a~1,PROD)";
  private static final String OTHER = "urn:li:dataset:(urn:li:dataPlatform:hive,db.b,PROD)";
  private static final Set<String> NO_URN_PROPERTIES = Set.of();
  private static final String BASE_DATASETS = "urn:li:structuredProperty:etl.baseDatasets";
  private static final String NOTE = "urn:li:structuredProperty:note";

  private static DataSchema schema(Class<?> aspect) throws Exception {
    return ((com.linkedin.data.template.RecordTemplate)
            aspect.getDeclaredConstructor().newInstance())
        .schema();
  }

  private static DataMap upstream(String dataset) {
    final DataMap audit = new DataMap();
    audit.put("time", 0L);
    audit.put("actor", "urn:li:corpuser:a");
    final DataMap upstream = new DataMap();
    upstream.put("auditStamp", audit);
    upstream.put("dataset", dataset);
    upstream.put("type", "COPY");
    return upstream;
  }

  private static DataMap lineage(String... datasets) {
    final DataList upstreams = new DataList();
    for (String dataset : datasets) {
      upstreams.add(upstream(dataset));
    }
    final DataMap data = new DataMap();
    data.put("upstreams", upstreams);
    return data;
  }

  @Test
  public void testCollectsAndRewritesOnlyUrnTypedValues() throws Exception {
    final DataSchema schema = schema(UpstreamLineage.class);
    final DataMap data = lineage(LIVE, OTHER);
    // Free text that looks like a URN is not a reference.
    final DataMap properties = new DataMap();
    properties.put("note", LIVE);
    data.getDataList("upstreams").getDataMap(0).put("properties", properties);

    final Set<String> found = new HashSet<>();
    UrnReferenceRewriter.collect(data, schema, NO_URN_PROPERTIES, found);
    assertEquals(found, Set.of(LIVE, OTHER, "urn:li:corpuser:a"));

    UrnReferenceRewriter.rewrite(data, schema, NO_URN_PROPERTIES, Map.of(LIVE, SNAPSHOT));

    assertEquals(data.getDataList("upstreams").getDataMap(0).getString("dataset"), SNAPSHOT);
    assertEquals(
        data.getDataList("upstreams").getDataMap(0).getDataMap("properties").getString("note"),
        LIVE);
    assertEquals(data.getDataList("upstreams").getDataMap(1).getString("dataset"), OTHER);
  }

  @Test
  public void testArrayItemsThatBecomeEqualAreCollapsed() throws Exception {
    final DataSchema schema = schema(Domains.class);
    // The entity references a domain and, already, the one it is rewritten to.
    final DataList domains = new DataList();
    domains.addAll(List.of("urn:li:domain:a", "urn:li:domain:b", "urn:li:domain:c"));
    final DataMap data = new DataMap();
    data.put("domains", domains);

    UrnReferenceRewriter.rewrite(
        data, schema, NO_URN_PROPERTIES, Map.of("urn:li:domain:a", "urn:li:domain:b"));

    assertEquals(
        data.getDataList("domains"), new DataList(List.of("urn:li:domain:b", "urn:li:domain:c")));
  }

  @Test
  public void testDuplicatesTheAspectAlreadyHadAreKept() throws Exception {
    final DataSchema schema = schema(Domains.class);
    final DataList domains = new DataList();
    domains.addAll(List.of("urn:li:domain:x", "urn:li:domain:x", "urn:li:domain:a"));
    final DataMap data = new DataMap();
    data.put("domains", domains);

    UrnReferenceRewriter.rewrite(
        data, schema, NO_URN_PROPERTIES, Map.of("urn:li:domain:a", "urn:li:domain:b"));

    assertEquals(
        data.getDataList("domains"),
        new DataList(List.of("urn:li:domain:x", "urn:li:domain:x", "urn:li:domain:b")));
  }

  @Test
  public void testRewritingADuplicateTheAspectAlreadyHadKeepsBothCopies() throws Exception {
    final DataList domains = new DataList();
    domains.addAll(List.of("urn:li:domain:a", "urn:li:domain:a"));
    final DataMap data = new DataMap();
    data.put("domains", domains);

    UrnReferenceRewriter.rewrite(
        data,
        schema(Domains.class),
        NO_URN_PROPERTIES,
        Map.of("urn:li:domain:a", "urn:li:domain:b"));

    assertEquals(
        data.getDataList("domains"), new DataList(List.of("urn:li:domain:b", "urn:li:domain:b")));
  }

  @Test
  public void testRewritesFromDifferentOriginalsToOneTargetAreCollapsed() throws Exception {
    // An aspect can reference both HEAD and its snapshot, and both are rewritten to one URN.
    final DataList domains = new DataList();
    domains.addAll(List.of("urn:li:domain:a", "urn:li:domain:c"));
    final DataMap data = new DataMap();
    data.put("domains", domains);

    UrnReferenceRewriter.rewrite(
        data,
        schema(Domains.class),
        NO_URN_PROPERTIES,
        Map.of("urn:li:domain:a", "urn:li:domain:b", "urn:li:domain:c", "urn:li:domain:b"));

    assertEquals(data.getDataList("domains"), new DataList(List.of("urn:li:domain:b")));
  }

  @Test
  public void testOwnerUrnsAreFollowedThroughRecordsInArrays() throws Exception {
    final DataMap owner = new DataMap();
    owner.put("owner", "urn:li:corpuser:a");
    owner.put("type", "DATAOWNER");
    final DataList owners = new DataList();
    owners.add(owner);
    final DataMap audit = new DataMap();
    audit.put("time", 0L);
    audit.put("actor", "urn:li:corpuser:auditor");
    final DataMap data = new DataMap();
    data.put("owners", owners);
    data.put("lastModified", audit);

    final Set<String> found = new HashSet<>();
    UrnReferenceRewriter.collect(data, schema(Ownership.class), NO_URN_PROPERTIES, found);

    assertEquals(found, Set.of("urn:li:corpuser:a", "urn:li:corpuser:auditor"));
  }

  private static DataMap assignment(String property, String... values) {
    final DataList list = new DataList();
    for (String value : values) {
      list.add(new DataMap(Map.of("string", value)));
    }
    final DataMap assignment = new DataMap();
    assignment.put("propertyUrn", property);
    assignment.put("values", list);
    return assignment;
  }

  @Test
  public void testValuesOfUrnValuedStructuredPropertiesAreReferences() throws Exception {
    final DataMap data = new DataMap();
    data.put(
        "properties",
        new DataList(
            List.of(assignment(BASE_DATASETS, LIVE, SNAPSHOT, OTHER), assignment(NOTE, LIVE))));
    final DataSchema schema = schema(StructuredProperties.class);

    final Set<String> found = new HashSet<>();
    UrnReferenceRewriter.collect(data, schema, Set.of(BASE_DATASETS), found);
    assertEquals(found, Set.of(BASE_DATASETS, NOTE, LIVE, SNAPSHOT, OTHER));

    UrnReferenceRewriter.rewrite(data, schema, Set.of(BASE_DATASETS), Map.of(LIVE, SNAPSHOT));

    // LIVE becomes SNAPSHOT, which the list already holds, so it collapses; the string property's
    // value that looks like a URN is left alone.
    assertEquals(data.getDataList("properties").get(0), assignment(BASE_DATASETS, SNAPSHOT, OTHER));
    assertEquals(data.getDataList("properties").get(1), assignment(NOTE, LIVE));
  }
}
