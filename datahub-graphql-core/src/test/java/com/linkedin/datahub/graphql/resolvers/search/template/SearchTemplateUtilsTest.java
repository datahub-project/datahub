package com.linkedin.datahub.graphql.resolvers.search.template;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static com.linkedin.datahub.graphql.TestUtils.getMockDenyContext;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.service.SearchTemplateService;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateType;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import javax.annotation.Nullable;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class SearchTemplateUtilsTest {

  private static final Urn OWNER = UrnUtils.getUrn("urn:li:corpuser:owner");
  private static final Urn OTHER = UrnUtils.getUrn("urn:li:corpuser:other");
  private static final Urn TEMPLATE = UrnUtils.getUrn("urn:li:searchTemplate:my-template");
  private static final Urn SYSTEM_TEMPLATE =
      UrnUtils.getUrn(Constants.SEARCH_TEMPLATE_FULLTEXT_URN);
  private static final OperationContext SYSTEM_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();

  @Test
  public void testAnyUserCreatesPersonal() {
    assertTrue(
        SearchTemplateUtils.canCreateSearchTemplate(
            SearchTemplateType.PERSONAL, getMockDenyContext(OTHER.toString())));
  }

  @Test
  public void testCreateGlobalNeedsPrivilege() {
    assertTrue(
        SearchTemplateUtils.canCreateSearchTemplate(
            SearchTemplateType.GLOBAL, getMockAllowContext(OTHER.toString())));
    assertFalse(
        SearchTemplateUtils.canCreateSearchTemplate(
            SearchTemplateType.GLOBAL, getMockDenyContext(OTHER.toString())));
  }

  @DataProvider(name = "updateCases")
  public Object[][] updateCases() {
    // stored type (null is unset), actor, manager, expected
    return new Object[][] {
      {SearchTemplateType.PERSONAL, OWNER, false, true},
      {SearchTemplateType.PERSONAL, OTHER, false, false},
      {SearchTemplateType.PERSONAL, OTHER, true, false},
      {SearchTemplateType.GLOBAL, OWNER, false, true},
      {SearchTemplateType.GLOBAL, OTHER, false, false},
      {SearchTemplateType.GLOBAL, OTHER, true, true},
      {null, OTHER, true, true},
      {null, OTHER, false, false},
    };
  }

  @Test(dataProvider = "updateCases")
  public void testCanUpdate(
      @Nullable SearchTemplateType storedType, Urn actor, boolean manager, boolean expected) {
    SearchTemplateService service = service(TEMPLATE, properties(storedType));

    assertEquals(
        SearchTemplateUtils.canUpdateSearchTemplate(
            SYSTEM_CONTEXT, service, TEMPLATE, null, context(actor, manager)),
        expected);
  }

  @Test
  public void testStoredTemplateIsReadWithTheSystemContext() {
    SearchTemplateService service = service(TEMPLATE, properties(SearchTemplateType.PERSONAL));

    SearchTemplateUtils.canUpdateSearchTemplate(
        SYSTEM_CONTEXT, service, TEMPLATE, SearchTemplateType.GLOBAL, context(OWNER, false));

    verify(service).getSearchTemplateProperties(same(SYSTEM_CONTEXT), eq(TEMPLATE));
    verify(service).getSearchTemplateOwnership(same(SYSTEM_CONTEXT), eq(TEMPLATE));
  }

  @DataProvider(name = "typeChangeCases")
  public Object[][] typeChangeCases() {
    // stored type, new type, actor, manager, expected
    return new Object[][] {
      // Make global: an owner who also holds the privilege.
      {SearchTemplateType.PERSONAL, SearchTemplateType.GLOBAL, OWNER, true, true},
      {SearchTemplateType.PERSONAL, SearchTemplateType.GLOBAL, OWNER, false, false},
      {SearchTemplateType.PERSONAL, SearchTemplateType.GLOBAL, OTHER, true, false},
      // Take back: an owner, with or without the privilege.
      {SearchTemplateType.GLOBAL, SearchTemplateType.PERSONAL, OWNER, false, true},
      {SearchTemplateType.GLOBAL, SearchTemplateType.PERSONAL, OTHER, true, false},
      // Unchanged type.
      {SearchTemplateType.GLOBAL, SearchTemplateType.GLOBAL, OTHER, true, true},
    };
  }

  @Test(dataProvider = "typeChangeCases")
  public void testCanChangeType(
      SearchTemplateType storedType,
      SearchTemplateType newType,
      Urn actor,
      boolean manager,
      boolean expected) {
    SearchTemplateService service = service(TEMPLATE, properties(storedType));

    assertEquals(
        SearchTemplateUtils.canUpdateSearchTemplate(
            SYSTEM_CONTEXT, service, TEMPLATE, newType, context(actor, manager)),
        expected);
  }

  @Test
  public void testSystemTemplatesAreRefused() {
    QueryContext ownerManager = context(OWNER, true);

    // A shipped id, even for an owner who manages global templates.
    SearchTemplateService shipped = service(SYSTEM_TEMPLATE, properties(SearchTemplateType.GLOBAL));
    assertFalse(
        SearchTemplateUtils.canUpdateSearchTemplate(
            SYSTEM_CONTEXT, shipped, SYSTEM_TEMPLATE, null, ownerManager));
    assertFalse(
        SearchTemplateUtils.canUpdateSearchTemplate(
            SYSTEM_CONTEXT, shipped, SYSTEM_TEMPLATE, SearchTemplateType.PERSONAL, ownerManager));

    // A template marked not editable.
    SearchTemplateService locked =
        service(TEMPLATE, properties(SearchTemplateType.GLOBAL).setEditable(false));
    assertFalse(
        SearchTemplateUtils.canUpdateSearchTemplate(
            SYSTEM_CONTEXT, locked, TEMPLATE, null, ownerManager));
    assertFalse(
        SearchTemplateUtils.canUpdateSearchTemplate(
            SYSTEM_CONTEXT, locked, TEMPLATE, SearchTemplateType.PERSONAL, ownerManager));
  }

  @Test
  public void testSystemOperationIsAllowed() {
    // The validator does not check a system operation; it still refuses deleting a shipped id.
    QueryContext system = mock(QueryContext.class);
    when(system.getOperationContext()).thenReturn(SYSTEM_CONTEXT);
    SearchTemplateService shipped = service(SYSTEM_TEMPLATE, properties(SearchTemplateType.GLOBAL));

    assertTrue(SearchTemplateUtils.canCreateSearchTemplate(SearchTemplateType.GLOBAL, system));
    assertTrue(
        SearchTemplateUtils.canUpdateSearchTemplate(
            SYSTEM_CONTEXT, shipped, SYSTEM_TEMPLATE, null, system));
    assertTrue(
        SearchTemplateUtils.canUpdateSearchTemplate(
            SYSTEM_CONTEXT,
            service(TEMPLATE, properties(SearchTemplateType.PERSONAL)),
            TEMPLATE,
            SearchTemplateType.GLOBAL,
            system));
  }

  @Test
  public void testMissingTemplateThrows() {
    SearchTemplateService service = mock(SearchTemplateService.class);
    QueryContext context = context(OWNER, true);

    assertThrows(
        IllegalArgumentException.class,
        () ->
            SearchTemplateUtils.canUpdateSearchTemplate(
                SYSTEM_CONTEXT, service, TEMPLATE, null, context));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SearchTemplateUtils.canUpdateSearchTemplate(
                SYSTEM_CONTEXT, service, TEMPLATE, SearchTemplateType.GLOBAL, context));
  }

  private static QueryContext context(Urn actor, boolean manager) {
    return manager ? getMockAllowContext(actor.toString()) : getMockDenyContext(actor.toString());
  }

  private static SearchTemplateProperties properties(@Nullable SearchTemplateType type) {
    SearchTemplateProperties properties = new SearchTemplateProperties().setName("My template");
    return type == null ? properties : properties.setType(type);
  }

  /** A stored template owned by {@link #OWNER}. */
  private static SearchTemplateService service(Urn urn, SearchTemplateProperties properties) {
    SearchTemplateService service = mock(SearchTemplateService.class);
    when(service.getSearchTemplateProperties(any(), eq(urn))).thenReturn(properties);
    when(service.getSearchTemplateOwnership(any(), eq(urn)))
        .thenReturn(
            new Ownership()
                .setOwners(
                    new OwnerArray(
                        new Owner().setOwner(OWNER).setType(OwnershipType.TECHNICAL_OWNER))));
    return service;
  }
}
