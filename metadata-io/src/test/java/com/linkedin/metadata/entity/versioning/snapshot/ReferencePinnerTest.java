package com.linkedin.metadata.entity.versioning.snapshot;

import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.dataset.UpstreamLineage;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.versioning.PinnedReference;
import com.linkedin.metadata.entity.versioning.PinnedReference.Status;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class ReferencePinnerTest {

  private static final Urn LIVE =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.a,PROD)");
  private static final Urn SNAPSHOT =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.a~1,PROD)");

  /** HEAD of a set that has a snapshot. */
  private static final Urn PINNABLE =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.b,PROD)");

  private static final Urn PINNABLE_SNAPSHOT =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.b~3,PROD)");

  /** HEAD of a set with no snapshot yet. */
  private static final Urn HEAD_WITHOUT_SNAPSHOT =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.c,PROD)");

  /** Not in any version set. */
  private static final Urn UNVERSIONED =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.d,PROD)");

  /** HEAD of a set whose latest is a regular version, not a snapshot. */
  private static final Urn HEAD_WITH_REGULAR_LATEST =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.e,PROD)");

  private static final Urn REGULAR_LATEST =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.e_v2,PROD)");

  /** Labelled HEAD in SET_B, whose head is PINNABLE: an ordinary version with a free-text label. */
  private static final Urn LABELLED_HEAD_NOT_HEAD =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.f,PROD)");

  /** Labelled HEAD, but its version set row is gone. */
  private static final Urn LABELLED_HEAD_SET_GONE =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.g,PROD)");

  private static final Urn SET_GONE = UrnUtils.getUrn("urn:li:versionSet:(gone,dataset)");

  private static final Urn SET_B = UrnUtils.getUrn("urn:li:versionSet:(b,dataset)");
  private static final Urn SET_C = UrnUtils.getUrn("urn:li:versionSet:(c,dataset)");
  private static final Urn SET_E = UrnUtils.getUrn("urn:li:versionSet:(e,dataset)");

  private static final Urn LIVE_ID_COLUMN = UrnUtils.getUrn("urn:li:schemaField:(" + LIVE + ",id)");

  /** The one column copy PINNABLE's latest snapshot holds. */
  private static final Urn PINNABLE_SNAPSHOT_ID_COLUMN =
      UrnUtils.getUrn("urn:li:schemaField:(" + PINNABLE_SNAPSHOT + ",id)");

  private OperationContext primary;

  private static Aspect versionProperties(Urn set) {
    return versionProperties(set, "HEAD", false);
  }

  private static Aspect versionProperties(Urn set, String label, boolean snapshot) {
    return new Aspect(
        new VersionProperties()
            .setVersionSet(set)
            .setVersion(new VersionTag().setVersionTag(label))
            .setSortId("AAAAAAAA")
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setIsSnapshot(snapshot)
            .data());
  }

  private static Aspect versionSet(Urn head, Urn latest) {
    return new Aspect(
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setHead(head)
            .setLatest(latest)
            .data());
  }

  @BeforeMethod
  public void setup() {
    final Map<Urn, Map<String, Aspect>> stored = new HashMap<>();
    stored.put(PINNABLE, Map.of(VERSION_PROPERTIES_ASPECT_NAME, versionProperties(SET_B)));
    stored.put(
        HEAD_WITHOUT_SNAPSHOT, Map.of(VERSION_PROPERTIES_ASPECT_NAME, versionProperties(SET_C)));
    stored.put(
        LABELLED_HEAD_NOT_HEAD, Map.of(VERSION_PROPERTIES_ASPECT_NAME, versionProperties(SET_B)));
    stored.put(
        LABELLED_HEAD_SET_GONE,
        Map.of(VERSION_PROPERTIES_ASPECT_NAME, versionProperties(SET_GONE)));
    stored.put(
        SET_B, Map.of(VERSION_SET_PROPERTIES_ASPECT_NAME, versionSet(PINNABLE, PINNABLE_SNAPSHOT)));
    stored.put(
        PINNABLE_SNAPSHOT,
        Map.of(VERSION_PROPERTIES_ASPECT_NAME, versionProperties(SET_B, "3", true)));
    stored.put(
        HEAD_WITH_REGULAR_LATEST, Map.of(VERSION_PROPERTIES_ASPECT_NAME, versionProperties(SET_E)));
    stored.put(
        REGULAR_LATEST,
        Map.of(VERSION_PROPERTIES_ASPECT_NAME, versionProperties(SET_E, "v2", false)));
    stored.put(
        SET_E,
        Map.of(
            VERSION_SET_PROPERTIES_ASPECT_NAME,
            versionSet(HEAD_WITH_REGULAR_LATEST, REGULAR_LATEST)));
    stored.put(
        SET_C,
        Map.of(
            VERSION_SET_PROPERTIES_ASPECT_NAME,
            versionSet(HEAD_WITHOUT_SNAPSHOT, HEAD_WITHOUT_SNAPSHOT)));

    final AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry())
        .thenReturn(TestOperationContexts.defaultEntityRegistry());
    when(aspectRetriever.getLatestAspectObjects(
            any(OperationFingerprint.class), anySet(), anySet()))
        .thenAnswer(
            inv -> {
              final Map<Urn, Map<String, Aspect>> result = new HashMap<>();
              for (Urn urn : (Set<Urn>) inv.getArgument(1)) {
                if (stored.containsKey(urn)) {
                  result.put(urn, stored.get(urn));
                }
              }
              return result;
            });
    when(aspectRetriever.entityExists(any(OperationFingerprint.class), anySet()))
        .thenAnswer(
            inv ->
                ((Set<Urn>) inv.getArgument(1))
                    .stream()
                        .collect(
                            Collectors.toMap(u -> u, u -> u.equals(PINNABLE_SNAPSHOT_ID_COLUMN))));
    primary =
        TestOperationContexts.systemContextNoSearchAuthorization(
            RetrieverContext.builder()
                .aspectRetriever(aspectRetriever)
                .cachingAspectRetriever(
                    TestOperationContexts.emptyActiveUsersAspectRetriever(
                        TestOperationContexts::defaultEntityRegistry))
                .graphRetriever(mock(GraphRetriever.class))
                .searchRetriever(mock(SearchRetriever.class))
                .build());
  }

  private static DataMap lineage(Urn... datasets) {
    final DataList upstreams = new DataList();
    for (Urn dataset : datasets) {
      final DataMap audit = new DataMap();
      audit.put("time", 0L);
      audit.put("actor", "urn:li:corpuser:a");
      final DataMap upstream = new DataMap();
      upstream.put("auditStamp", audit);
      upstream.put("dataset", dataset.toString());
      upstream.put("type", "COPY");
      upstreams.add(upstream);
    }
    final DataMap data = new DataMap();
    data.put("upstreams", upstreams);
    return data;
  }

  private ReferencePinner.Plan plan(String... references) {
    return ReferencePinner.plan(
        primary,
        LIVE,
        SNAPSHOT,
        Set.of(LIVE_ID_COLUMN),
        Set.of(),
        new HashSet<>(List.of(references)));
  }

  @Test
  public void testSelfHeadOfSetsAndUnversionedReferences() {
    final ReferencePinner.Plan plan =
        plan(
            LIVE.toString(),
            PINNABLE.toString(),
            HEAD_WITHOUT_SNAPSHOT.toString(),
            UNVERSIONED.toString());

    assertEquals(plan.rewrites().get(LIVE.toString()), SNAPSHOT.toString());
    assertEquals(plan.rewrites().get(PINNABLE.toString()), PINNABLE_SNAPSHOT.toString());
    assertTrue(!plan.rewrites().containsKey(HEAD_WITHOUT_SNAPSHOT.toString()));
    assertTrue(!plan.rewrites().containsKey(UNVERSIONED.toString()));
    // Both stay live: HEAD of a set with no snapshot yet, and an entity in no set at all.
    assertEquals(plan.liveVersionable(), Set.of(HEAD_WITHOUT_SNAPSHOT, UNVERSIONED));
  }

  @Test
  public void testHeadWhoseLatestIsARegularVersionStaysLive() {
    final ReferencePinner.Plan plan = plan(HEAD_WITH_REGULAR_LATEST.toString());

    assertTrue(plan.rewrites().isEmpty(), plan.rewrites().toString());
    assertEquals(plan.liveVersionable(), Set.of(HEAD_WITH_REGULAR_LATEST));
  }

  @Test
  public void testLabelledHeadThatIsNotItsSetsHeadIsNeitherPinnedNorLive() {
    final ReferencePinner.Plan plan =
        plan(LABELLED_HEAD_NOT_HEAD.toString(), LABELLED_HEAD_SET_GONE.toString());

    assertTrue(plan.rewrites().isEmpty(), plan.rewrites().toString());
    assertTrue(plan.liveVersionable().isEmpty(), plan.liveVersionable().toString());
  }

  @Test
  public void testSchemaFieldUnderPinnedHeadGetsItsParentRewritten() {
    final String column = "urn:li:schemaField:(" + PINNABLE + ",id)";
    final String ownColumn = "urn:li:schemaField:(" + LIVE + ",id)";

    final ReferencePinner.Plan plan = plan(column, ownColumn);

    assertEquals(plan.rewrites().get(column), "urn:li:schemaField:(" + PINNABLE_SNAPSHOT + ",id)");
    assertEquals(plan.rewrites().get(ownColumn), "urn:li:schemaField:(" + SNAPSHOT + ",id)");
  }

  @Test
  public void testColumnsOutsideTheSnapshotStayLiveAndAreReported() {
    // HEAD's schemaMetadata doesn't name "dropped"; the other dataset's snapshot has no copy of
    // "other". Both stay live and both are reported.
    final String otherColumn = "urn:li:schemaField:(" + PINNABLE + ",other)";
    final String ownUnnamed = "urn:li:schemaField:(" + LIVE + ",dropped)";

    final ReferencePinner.Plan plan = plan(otherColumn, ownUnnamed);

    assertTrue(plan.rewrites().isEmpty(), plan.rewrites().toString());
    final DataMap data = new DataMap();
    final DataList fineGrained = new DataList();
    data.put("fineGrainedLineages", fineGrained);
    final DataMap fine = new DataMap();
    fine.put("upstreamType", "FIELD_SET");
    fine.put("downstreamType", "FIELD");
    fine.put("upstreams", new DataList(List.of(otherColumn)));
    fine.put("downstreams", new DataList(List.of(ownUnnamed)));
    fineGrained.add(fine);
    data.put("upstreams", new DataList());

    assertEquals(
        ReferencePinner.report("upstreamLineage", data, new UpstreamLineage().schema(), LIVE, plan),
        List.of(
            new PinnedReference(
                "upstreamLineage",
                UrnUtils.getUrn(otherColumn),
                UrnUtils.getUrn(otherColumn),
                Status.LIVE),
            new PinnedReference(
                "upstreamLineage",
                UrnUtils.getUrn(ownUnnamed),
                UrnUtils.getUrn(ownUnnamed),
                Status.LIVE)));
  }

  @Test
  public void testReportListsPinnedAndLiveButNotSelfReferences() {
    final DataMap data = lineage(LIVE, PINNABLE, HEAD_WITHOUT_SNAPSHOT, UNVERSIONED, PINNABLE);
    final ReferencePinner.Plan plan =
        plan(
            LIVE.toString(),
            PINNABLE.toString(),
            HEAD_WITHOUT_SNAPSHOT.toString(),
            UNVERSIONED.toString());

    final List<PinnedReference> report =
        ReferencePinner.report("upstreamLineage", data, new UpstreamLineage().schema(), LIVE, plan);

    assertEquals(report.size(), 3, report.toString());
    final PinnedReference pinned =
        report.stream().filter(r -> r.status() == Status.PINNED).findFirst().orElseThrow();
    assertEquals(pinned.from(), PINNABLE);
    assertEquals(pinned.to(), PINNABLE_SNAPSHOT);
    assertEquals(
        report.stream()
            .filter(r -> r.status() == Status.LIVE)
            .map(PinnedReference::from)
            .collect(Collectors.toSet()),
        Set.of(HEAD_WITHOUT_SNAPSHOT, UNVERSIONED));
  }
}
