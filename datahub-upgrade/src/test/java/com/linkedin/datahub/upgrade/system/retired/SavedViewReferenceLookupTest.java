package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.criterion;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.negated;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.orFilter;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.row;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.run;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.stored;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.identity.CorpUserAppearanceSettings;
import com.linkedin.identity.CorpUserSettings;
import com.linkedin.identity.CorpUserViewsSettings;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.settings.global.GlobalSettingsInfo;
import com.linkedin.settings.global.GlobalViewsSettings;
import com.linkedin.settings.global.McpServerConfig;
import com.linkedin.settings.global.McpServerConfigArray;
import com.linkedin.settings.global.McpSettings;
import com.linkedin.view.DataHubViewDefinition;
import com.linkedin.view.DataHubViewInfo;
import com.linkedin.view.DataHubViewType;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class SavedViewReferenceLookupTest {

  private static final String VIEW = "urn:li:dataHubView:v1";
  private static final String OTHER_VIEW = "urn:li:dataHubView:v2";
  private static final Urn VIEW_URN = UrnUtils.getUrn(VIEW);

  private AspectDao aspectDao;

  @BeforeMethod
  public void setup() {
    aspectDao = mock(AspectDao.class);
  }

  @Test
  public void testFindsTheTypeInTheEntityTypesAndTheFilter() {
    storedViews(
        row(
            VIEW,
            "dataHubViewInfo",
            view(
                List.of("dataset", "OLD_THING"),
                orFilter(negated(criterion("_entityType", "oldThing"))))),
        row(
            OTHER_VIEW,
            "dataHubViewInfo",
            view(List.of("dataset"), orFilter(criterion("tags", "oldThing")))));

    RetiredReferenceFindings findings = lookup().find(run());

    assertEquals(findings.found(), 2);
    assertEquals(
        findings.samples(),
        List.of(
            new RetiredReferenceFindings.Sample(
                VIEW, "dataHubViewInfo.definition.entityTypes: OLD_THING"),
            new RetiredReferenceFindings.Sample(
                VIEW,
                "dataHubViewInfo.definition.filter.or[0].and[0]: _entityType NOT EQUAL oldThing")));
  }

  @Test
  public void testDoesNotLookForUsersWhenNoViewNamesTheType() {
    storedViews(
        row(
            VIEW,
            "dataHubViewInfo",
            view(List.of("dataset"), orFilter(criterion("platform", "x")))));

    RetiredReferenceFindings findings = lookup().find(run());

    assertEquals(findings.found(), 0);
    verify(aspectDao, never()).streamAspects("corpuser", "corpUserSettings");
  }

  @Test
  public void testTheRecordNamesWhatUsesTheView() {
    storedViews(row(VIEW, "dataHubViewInfo", view(List.of("oldThing"), new Filter())));
    when(aspectDao.getAspect(
            any(), eq("urn:li:globalSettings:0"), eq("globalSettingsInfo"), eq(0L)))
        .thenReturn(
            row(
                "urn:li:globalSettings:0",
                "globalSettingsInfo",
                new GlobalSettingsInfo()
                    .setViews(new GlobalViewsSettings().setDefaultView(VIEW_URN))
                    .setMcpSettings(
                        new McpSettings()
                            .setServers(
                                new McpServerConfigArray(
                                    List.of(
                                        new McpServerConfig()
                                            .setSlug("sales")
                                            .setName("Sales")
                                            .setViewUrn(VIEW_URN)))))));
    stored(
        aspectDao,
        "corpuser",
        "corpUserSettings",
        row("urn:li:corpuser:u", "corpUserSettings", userDefaultView(VIEW_URN)),
        row(
            "urn:li:corpuser:other",
            "corpUserSettings",
            userDefaultView(UrnUtils.getUrn(OTHER_VIEW))));
    RetiredTombstoneRun run = run();

    new RetiredReferenceLookupsCheck("referenceLookups", List.of(lookup()), Set.of())
        .skipReason(run);

    Map<String, String> report = run.getReport();
    assertEquals(report.get("count.savedViews.found"), "1");
    assertEquals(report.get("savedViews.level"), "STOP");
    assertEquals(report.get("savedViews.sample.0"), VIEW);
    assertEquals(
        report.get("savedViews.sample.0.field"),
        "dataHubViewInfo.definition.entityTypes: oldThing");
    assertEquals(
        report.get("savedViews.sample.0.usedBy"),
        "urn:li:globalSettings:0 globalSettingsInfo.views.defaultView; "
            + "urn:li:globalSettings:0 globalSettingsInfo.mcpSettings.servers[sales].viewUrn; "
            + "urn:li:corpuser:u corpUserSettings.views.defaultView");
    assertEquals(report.get("savedViews.sample.0.usedByCount"), "3");
    assertTrue(!report.containsKey("savedViews.usedByFailed"));
    RetiredReferenceLookupsCheckTest.assertFollowsTheConvention(report);
  }

  @Test
  public void testAFailedReadOfTheUsersStillSkipsForTheView() {
    storedViews(row(VIEW, "dataHubViewInfo", view(List.of("oldThing"), new Filter())));
    when(aspectDao.streamAspects("corpuser", "corpUserSettings"))
        .thenThrow(new RuntimeException("connection lost"));
    RetiredTombstoneRun run = run();

    Optional<String> skipReason =
        new RetiredReferenceLookupsCheck("referenceLookups", List.of(lookup()), Set.of())
            .skipReason(run);

    assertTrue(skipReason.isPresent());
    assertEquals(run.getReport().get("count.savedViews.found"), "1");
    assertEquals(run.getReport().get("savedViews.usedByFailed"), "1");
  }

  @Test
  public void testALockLostWhileReadingTheUsersStopsTheLookup() {
    storedViews(row(VIEW, "dataHubViewInfo", view(List.of("oldThing"), new Filter())));
    stored(
        aspectDao,
        "corpuser",
        "corpUserSettings",
        Collections.nCopies(
                StoredFilterReferenceLookup.RENEW_LOCK_EVERY,
                row(
                    "urn:li:corpuser:u",
                    "corpUserSettings",
                    userDefaultView(UrnUtils.getUrn(OTHER_VIEW))))
            .toArray(new EntityAspect[0]));
    AtomicInteger renewals = new AtomicInteger();
    // Held when the users' scan starts, lost at the renewal within it.
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            StoredFilterTestSupport.OP_CONTEXT,
            "run-1",
            StoredFilterTestSupport.OLD_THING,
            false,
            Map.of(),
            () -> renewals.incrementAndGet() == 1);

    expectThrows(RetiredEntitiesLockLostException.class, () -> lookup().find(run));
  }

  private SavedViewReferenceLookup lookup() {
    return new SavedViewReferenceLookup(aspectDao);
  }

  private void storedViews(EntityAspect... rows) {
    stored(aspectDao, "dataHubView", "dataHubViewInfo", rows);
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

  private static CorpUserSettings userDefaultView(Urn view) {
    return new CorpUserSettings()
        .setAppearance(new CorpUserAppearanceSettings())
        .setViews(new CorpUserViewsSettings().setDefaultView(view));
  }
}
