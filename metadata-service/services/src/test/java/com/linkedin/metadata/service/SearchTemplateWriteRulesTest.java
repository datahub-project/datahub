package com.linkedin.metadata.service;

import static com.linkedin.search.template.SearchTemplateType.GLOBAL;
import static com.linkedin.search.template.SearchTemplateType.PERSONAL;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.search.template.SearchTemplateDefaultRoute;
import com.linkedin.search.template.SearchTemplateLadder;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRoute;
import com.linkedin.search.template.SearchTemplateRouteArray;
import com.linkedin.view.DataHubViewType;
import java.util.List;
import java.util.Set;
import org.testng.annotations.Test;

public class SearchTemplateWriteRulesTest {
  private static final Urn ALICE = UrnUtils.getUrn("urn:li:corpuser:alice");
  private static final Urn GROUP = UrnUtils.getUrn("urn:li:corpGroup:team");
  private static final Urn CUSTOM = UrnUtils.getUrn("urn:li:searchTemplate:custom");
  private static final Urn FULLTEXT = UrnUtils.getUrn("urn:li:searchTemplate:fulltext");

  private static Urn template(String id) {
    return UrnUtils.getUrn("urn:li:searchTemplate:" + id);
  }

  @Test
  public void testUnsetTypeIsGlobalAndSystemWinsOverType() {
    assertEquals(SearchTemplateWriteRules.effectiveType(new SearchTemplateProperties()), GLOBAL);
    assertEquals(
        SearchTemplateWriteRules.effectiveType(new SearchTemplateProperties().setType(PERSONAL)),
        PERSONAL);
    assertTrue(SearchTemplateWriteRules.isSystem(FULLTEXT, null));
    assertTrue(
        SearchTemplateWriteRules.isSystem(
            CUSTOM, new SearchTemplateProperties().setEditable(false)));
    assertFalse(SearchTemplateWriteRules.isSystem(CUSTOM, new SearchTemplateProperties()));
  }

  @Test
  public void testOnlyUserOwnersCount() {
    Ownership ownership =
        new Ownership()
            .setOwners(
                new OwnerArray(
                    List.of(
                        new Owner().setOwner(ALICE).setType(OwnershipType.TECHNICAL_OWNER),
                        new Owner().setOwner(GROUP).setType(OwnershipType.TECHNICAL_OWNER))));
    assertEquals(SearchTemplateWriteRules.userOwners(ownership), Set.of(ALICE));
    assertFalse(SearchTemplateWriteRules.isOwner(ownership, GROUP));
    assertFalse(SearchTemplateWriteRules.isOwner(null, ALICE));
  }

  @Test
  public void testWhoMayCreateUpdateAndChangeType() {
    assertTrue(SearchTemplateWriteRules.canCreate(PERSONAL, false));
    assertFalse(SearchTemplateWriteRules.canCreate(GLOBAL, false));
    assertTrue(SearchTemplateWriteRules.canCreate(GLOBAL, true));

    assertFalse(SearchTemplateWriteRules.canUpdate(PERSONAL, false, true));
    assertTrue(SearchTemplateWriteRules.canUpdate(PERSONAL, true, false));
    assertTrue(SearchTemplateWriteRules.canUpdate(GLOBAL, false, true));
    assertFalse(SearchTemplateWriteRules.canUpdate(GLOBAL, false, false));

    assertFalse(SearchTemplateWriteRules.canChangeType(PERSONAL, GLOBAL, true, false));
    assertFalse(SearchTemplateWriteRules.canChangeType(PERSONAL, GLOBAL, false, true));
    assertTrue(SearchTemplateWriteRules.canChangeType(PERSONAL, GLOBAL, true, true));
    assertTrue(SearchTemplateWriteRules.canChangeType(GLOBAL, PERSONAL, true, false));
    assertFalse(SearchTemplateWriteRules.canChangeType(GLOBAL, PERSONAL, false, true));
  }

  @Test
  public void testReferencesAreTheTemplatesOwnFields() {
    SearchTemplateRoute route =
        new SearchTemplateRoute().setQueryRegex("x").setTemplate(template("route"));
    SearchTemplateProperties properties =
        new SearchTemplateProperties()
            .setParent(template("parent"))
            .setRoutes(new SearchTemplateRouteArray(List.of(route)))
            .setDefaultRoute(new SearchTemplateDefaultRoute().setTemplate(template("default")))
            .setLadder(
                new SearchTemplateLadder()
                    .setNext(template("next"))
                    .setParallel(new UrnArray(List.of(template("member")))))
            .setRanking(new SearchTemplateRanking().setTemplate(template("ranking").toString()));
    assertEquals(
        List.copyOf(SearchTemplateWriteRules.references(properties)),
        List.of(
            template("parent"),
            template("route"),
            template("default"),
            template("next"),
            template("member"),
            template("ranking")));
    properties.setRanking(new SearchTemplateRanking().setTemplate("not a urn"));
    assertFalse(SearchTemplateWriteRules.references(properties).contains(template("ranking")));
  }

  @Test
  public void testWhatATemplateAndAViewMayReference() {
    SearchTemplateProperties personal = new SearchTemplateProperties().setType(PERSONAL);
    Ownership alices =
        new Ownership()
            .setOwners(
                new OwnerArray(
                    List.of(new Owner().setOwner(ALICE).setType(OwnershipType.TECHNICAL_OWNER))));
    assertFalse(SearchTemplateWriteRules.templateMayReference(CUSTOM, personal));
    assertTrue(
        SearchTemplateWriteRules.templateMayReference(CUSTOM, new SearchTemplateProperties()));
    assertTrue(SearchTemplateWriteRules.templateMayReference(FULLTEXT, null));

    assertTrue(
        SearchTemplateWriteRules.viewMayReference(
            DataHubViewType.PERSONAL, ALICE, CUSTOM, personal, alices));
    assertFalse(
        SearchTemplateWriteRules.viewMayReference(
            DataHubViewType.GLOBAL, ALICE, CUSTOM, personal, alices));
    assertFalse(
        SearchTemplateWriteRules.viewMayReference(
            DataHubViewType.PERSONAL,
            UrnUtils.getUrn("urn:li:corpuser:bob"),
            CUSTOM,
            personal,
            alices));
  }
}
