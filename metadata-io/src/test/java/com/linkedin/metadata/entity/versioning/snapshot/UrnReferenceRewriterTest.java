package com.linkedin.metadata.entity.versioning.snapshot;

import static org.testng.Assert.assertEquals;

import com.linkedin.common.Ownership;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.dataset.UpstreamLineage;
import com.linkedin.domain.Domains;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.Test;

public class UrnReferenceRewriterTest {

  private static final String LIVE = "urn:li:dataset:(urn:li:dataPlatform:hive,db.a,PROD)";
  private static final String SNAPSHOT = "urn:li:dataset:(urn:li:dataPlatform:hive,db.a~1,PROD)";
  private static final String OTHER = "urn:li:dataset:(urn:li:dataPlatform:hive,db.b,PROD)";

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
    UrnReferenceRewriter.collect(data, schema, found);
    assertEquals(found, Set.of(LIVE, OTHER, "urn:li:corpuser:a"));

    UrnReferenceRewriter.rewrite(data, schema, Map.of(LIVE, SNAPSHOT));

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

    UrnReferenceRewriter.rewrite(data, schema, Map.of("urn:li:domain:a", "urn:li:domain:b"));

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

    UrnReferenceRewriter.rewrite(data, schema, Map.of("urn:li:domain:a", "urn:li:domain:b"));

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
        data, schema(Domains.class), Map.of("urn:li:domain:a", "urn:li:domain:b"));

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
    UrnReferenceRewriter.collect(data, schema(Ownership.class), found);

    assertEquals(found, Set.of("urn:li:corpuser:a", "urn:li:corpuser:auditor"));
  }
}
