package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.RetiredReferenceLookupsCheckTest.assertFollowsTheConvention;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.OP_CONTEXT;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.criterion;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.orFilter;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.row;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.stored;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.module.AssetCollectionModuleParams;
import com.linkedin.module.DataHubPageModuleParams;
import com.linkedin.module.DataHubPageModuleProperties;
import com.linkedin.module.DataHubPageModuleType;
import com.linkedin.module.DataHubPageModuleVisibility;
import com.linkedin.module.PageModuleScope;
import com.linkedin.view.DataHubViewDefinition;
import com.linkedin.view.DataHubViewInfo;
import com.linkedin.view.DataHubViewType;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * The stored-filter lookups for an aspect tombstone, run by the lookups check as the cleanup runs
 * them, against the real entity registry: a filter on a search field only the retired aspect wrote
 * stops the tombstone, and one on a field another aspect of the type still declares doesn't.
 */
public class RetiredAspectStoredFilterLookupsTest {

  private static final String VIEW = "urn:li:dataHubView:v1";

  /** {@code name} (datasetProperties) and {@code platform} (datasetKey) stay on datasets. */
  private static final RetiredTombstone OLD_ASPECT =
      RetiredTombstone.ofAspect(
          "dataset",
          "oldAspect",
          List.of("oldField", "hasOldField", "name", "platform"),
          List.of());

  private static final RetiredTombstone GLOBAL_TAGS =
      RetiredTombstone.ofAspect(
          "dataset", "globalTags", List.of("tags", "hasTags"), List.of("TaggedWith"));

  private AspectDao aspectDao;

  @BeforeMethod
  public void setup() {
    aspectDao = mock(AspectDao.class);
  }

  @Test
  public void testASavedViewOnTheRetiredAspectsFieldStopsTheTombstone() {
    stored(
        aspectDao,
        "dataHubView",
        "dataHubViewInfo",
        row(
            VIEW,
            "dataHubViewInfo",
            view(List.of("dataset"), orFilter(criterion("platform", "x"), criterion("oldField")))));
    RetiredTombstoneRun run = run(OLD_ASPECT);

    Optional<String> reason = check().skipReason(run);

    assertEquals(reason, Optional.of("references found: savedViews=1"));
    Map<String, String> report = run.getReport();
    assertEquals(report.get("count.savedViews.found"), "1");
    assertEquals(report.get("savedViews.level"), "STOP");
    assertEquals(report.get("savedViews.sample.0"), VIEW);
    assertEquals(
        report.get("savedViews.sample.0.field"),
        "dataHubViewInfo.definition.filter.or[1].and[0]: oldField EQUAL");
    assertEquals(
        report.get("incomingEdges.skipReason"),
        RetiredReferenceLookupsCheck.ASPECT_TOMBSTONE_REASON);
    assertFollowsTheConvention(report);
  }

  @Test
  public void testAFieldAnotherAspectOfTheTypeStillDeclaresDoesNotStopTheTombstone() {
    stored(
        aspectDao,
        "dataHubView",
        "dataHubViewInfo",
        row(
            VIEW,
            "dataHubViewInfo",
            view(List.of("dataset"), orFilter(criterion("name", "x"), criterion("platform")))));
    RetiredTombstoneRun run = run(OLD_ASPECT);

    Optional<String> reason = check().skipReason(run);

    assertEquals(reason, Optional.empty());
    assertEquals(run.getReport().get("count.savedViews.found"), "0");
  }

  /**
   * A view whose own type list leaves out the aspect's entity type never searches its documents, so
   * a filter on the field doesn't stop the tombstone; an empty list means every type.
   */
  @Test
  public void testARecordScopedToOtherTypesDoesNotStopTheTombstone() {
    stored(
        aspectDao,
        "dataHubView",
        "dataHubViewInfo",
        row(VIEW, "dataHubViewInfo", view(List.of("CHART"), orFilter(criterion("oldField")))),
        row(
            "urn:li:dataHubView:all",
            "dataHubViewInfo",
            view(List.of(), orFilter(criterion("oldField")))));
    RetiredTombstoneRun run = run(OLD_ASPECT);

    Optional<String> reason = check().skipReason(run);

    assertEquals(reason, Optional.of("references found: savedViews=1"));
    assertEquals(run.getReport().get("savedViews.sample.0"), "urn:li:dataHubView:all");
  }

  /** A home page module's stored asset filter is a search filter too. */
  @Test
  public void testAPageModuleFilterOnTheRetiredAspectsFieldStopsTheTombstone() {
    storedPageModule(
        """
        {"type":"logical","operator":"and","operands":[
          {"type":"property","property":"platform","operator":"equals",
           "values":["urn:li:dataPlatform:hive"]},
          {"type":"logical","operator":"not","operands":[
            {"type":"property","property":"oldField",
             "operator":"exists"}]}]}
        """);
    RetiredTombstoneRun run = run(OLD_ASPECT);

    Optional<String> reason =
        new RetiredReferenceLookupsCheck(
                "referenceLookups",
                List.of(new PageModuleFilterReferenceLookup(aspectDao)),
                Set.of())
            .skipReason(run);

    assertEquals(reason, Optional.of("references found: pageModuleFilters=1"));
    assertEquals(
        run.getReport().get("pageModuleFilters.sample.0.field"),
        PageModuleFilterReferenceLookup.ASSET_COLLECTION_FILTER
            + ".criteria[1]: oldField NOT EXISTS");
    assertFollowsTheConvention(run.getReport());
  }

  @Test
  public void testAPageModuleFilterThatIsntJsonCountsAsFailed() {
    storedPageModule("{not json");

    RetiredReferenceFindings findings =
        new PageModuleFilterReferenceLookup(aspectDao).find(run(OLD_ASPECT));

    assertEquals(findings.failed(), 1);
    assertEquals(findings.found(), 0);
  }

  private void storedPageModule(String dynamicFilterJson) {
    AuditStamp stamp = new AuditStamp().setTime(0L).setActor(UrnUtils.getUrn("urn:li:corpuser:a"));
    DataHubPageModuleProperties module =
        new DataHubPageModuleProperties()
            .setName("module")
            .setType(DataHubPageModuleType.ASSET_COLLECTION)
            .setVisibility(new DataHubPageModuleVisibility().setScope(PageModuleScope.GLOBAL))
            .setParams(
                new DataHubPageModuleParams()
                    .setAssetCollectionParams(
                        new AssetCollectionModuleParams()
                            .setAssetUrns(new UrnArray())
                            .setDynamicFilterJson(dynamicFilterJson)))
            .setCreated(stamp)
            .setLastModified(stamp);
    stored(
        aspectDao,
        "dataHubPageModule",
        "dataHubPageModuleProperties",
        row("urn:li:dataHubPageModule:m", "dataHubPageModuleProperties", module));
  }

  /** An entity type tombstone: a module filter on the type or a urn of it stops it. */
  @Test
  public void testAPageModuleFilterOnTheTypeStopsAnEntityTypeTombstone() {
    Filter filter =
        PageModuleFilterReferenceLookup.filter(
            """
            {"type":"logical","operator":"or","operands":[
              {"type":"property","property":"_entityType","operator":"equals",
               "values":["OLD_THING"]},
              {"type":"property","property":"owners","operator":"equals",
               "values":["urn:li:corpuser:u"]}]}
            """);

    List<String> places = new ArrayList<>();
    StoredFilterMatching.addFilterPlaces(
        places,
        "f",
        filter,
        StoredFilterMatching.Target.of(
            RetiredTombstone.ofEntityType("oldThing", false), OP_CONTEXT.getEntityRegistry()));

    assertEquals(places, List.of("f.criteria[0]: _entityType EQUAL OLD_THING"));
  }

  @Test
  public void testAnEntityTypeTombstoneStillLooksForTheTypeOnly() {
    stored(
        aspectDao,
        "dataHubView",
        "dataHubViewInfo",
        row(
            VIEW,
            "dataHubViewInfo",
            view(
                List.of("dataset"),
                orFilter(criterion("oldField", "x"), criterion("_entityType", "oldThing")))));
    RetiredTombstoneRun run = run(RetiredTombstone.ofEntityType("oldThing", false));

    Optional<String> reason =
        new RetiredReferenceLookupsCheck(
                "referenceLookups", List.of(new SavedViewReferenceLookup(aspectDao)), Set.of())
            .skipReason(run);

    assertEquals(reason, Optional.of("references found: savedViews=1"));
    assertEquals(
        run.getReport().get("savedViews.sample.0.field"),
        "dataHubViewInfo.definition.filter.or[1].and[0]: _entityType EQUAL oldThing");
  }

  /** The saved view lookup and the graph lookup, which must not run for an aspect. */
  private RetiredReferenceLookupsCheck check() {
    return new RetiredReferenceLookupsCheck(
        "referenceLookups",
        List.of(
            new SavedViewReferenceLookup(aspectDao),
            new GraphEdgeReferenceLookup(
                new IncomingEdgeIndex(
                    (opContext, source) -> {
                      throw new AssertionError("The graph was read for an aspect tombstone");
                    },
                    null,
                    List.of()),
                new RelationshipFields(OP_CONTEXT.getEntityRegistry(), (aspect, path) -> false))),
        Set.of());
  }

  private static RetiredTombstoneRun run(RetiredTombstone tombstone) {
    return new RetiredTombstoneRun(OP_CONTEXT, "run-1", tombstone, false, Map.of(), () -> true);
  }

  private static DataHubViewInfo view(List<String> entityTypes, Filter filter) {
    AuditStamp stamp =
        new AuditStamp().setTime(0L).setActor(UrnUtils.getUrn("urn:li:corpuser:admin"));
    return new DataHubViewInfo()
        .setName("view")
        .setType(DataHubViewType.GLOBAL)
        .setDefinition(
            new DataHubViewDefinition()
                .setEntityTypes(new StringArray(entityTypes))
                .setFilter(filter))
        .setCreated(stamp)
        .setLastModified(stamp);
  }
}
