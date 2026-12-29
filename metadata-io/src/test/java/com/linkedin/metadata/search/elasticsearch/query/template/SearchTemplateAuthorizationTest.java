package com.linkedin.metadata.search.elasticsearch.query.template;

import static com.linkedin.metadata.Constants.DATAHUB_VIEW_ENTITY_NAME;
import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_FULLTEXT_URN;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.PatchMCP;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.validation.SearchTemplateValidator;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.service.SearchTemplateWriteRules;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateType;
import com.linkedin.view.DataHubViewDefinition;
import com.linkedin.view.DataHubViewInfo;
import com.linkedin.view.DataHubViewType;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import jakarta.json.Json;
import jakarta.json.JsonPatch;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.testng.annotations.Test;

/**
 * Who may write a search template, and which templates it may reference, as {@link
 * SearchTemplateValidator} decides them on every API: the proposal-time authorization with a user
 * session, and the pre-commit integrity rules whoever writes.
 */
public class SearchTemplateAuthorizationTest extends SearchTemplateFixture {
  private static final Urn ALICE = UrnUtils.getUrn("urn:li:corpuser:alice");
  private static final Urn BOB = UrnUtils.getUrn("urn:li:corpuser:bob");
  private static final Urn MANAGER = UrnUtils.getUrn("urn:li:corpuser:manager");
  private static final Urn MINE = UrnUtils.getUrn("urn:li:searchTemplate:mine");
  private static final Urn SHARED = UrnUtils.getUrn("urn:li:searchTemplate:shared");
  private static final Urn OTHER = UrnUtils.getUrn("urn:li:searchTemplate:other");
  private static final String MATCH_ALL = "{ \"match_all\": {} }";

  /** Grants the global template privilege to {@link #MANAGER} and to nobody else. */
  private static final Authorizer AUTHORIZER =
      new Authorizer() {
        @Override
        public AuthorizationResult authorize(AuthorizationRequest request) {
          boolean allowed =
              MANAGER.toString().equals(request.getActorUrn())
                  && PoliciesConfig.MANAGE_GLOBAL_SEARCH_TEMPLATES
                      .getType()
                      .equals(request.getPrivilege());
          return new AuthorizationResult(
              request,
              allowed ? AuthorizationResult.Type.ALLOW : AuthorizationResult.Type.DENY,
              null);
        }
      };

  // --- Create ---

  @Test
  public void testAnyUserCreatesAPersonalTemplateThatNamesThemAsOwner() {
    assertAllowed(ALICE, create(MINE, ALICE, personal("Mine")), owners(MINE, ALICE, ALICE));
    assertDenied(ALICE, "as an owner", create(MINE, ALICE, personal("Mine")));
    assertDenied(
        ALICE, "as an owner", create(MINE, ALICE, personal("Mine")), owners(MINE, ALICE, BOB));
  }

  @Test
  public void testOnlyAManagerCreatesAGlobalTemplate() {
    assertDenied(
        BOB,
        PoliciesConfig.MANAGE_GLOBAL_SEARCH_TEMPLATES.getType(),
        create(SHARED, BOB, global("Shared")));
    assertAllowed(MANAGER, create(SHARED, MANAGER, global("Shared")));
  }

  @Test
  public void testCreateNamesTheTypeAndCannotLockTheTemplate() {
    assertDenied(MANAGER, "Set type", create(SHARED, MANAGER, body("Untyped", MATCH_ALL, null)));
    SearchTemplateProperties locked = global("Locked");
    locked.setEditable(false);
    assertDenied(MANAGER, "editable", create(SHARED, MANAGER, locked));
  }

  @Test
  public void testUsersCannotWriteSystemTemplates() {
    Urn fulltext = UrnUtils.getUrn(SEARCH_TEMPLATE_FULLTEXT_URN);
    store(SEARCH_TEMPLATE_FULLTEXT_URN, body("Fulltext", MATCH_ALL, null).setEditable(false));
    assertDenied(
        MANAGER, "only be changed by the system", create(fulltext, MANAGER, global("Fulltext")));
    assertDenied(MANAGER, "only be changed by the system", owners(fulltext, MANAGER, MANAGER));
  }

  // --- Update and delete ---

  @Test
  public void testOnlyAnOwnerChangesAPersonalTemplate() {
    storePersonal(MINE, ALICE);
    assertAllowed(ALICE, create(MINE, ALICE, personal("Renamed")));
    assertDenied(BOB, "Only an owner", create(MINE, BOB, personal("Renamed")));
    // The privilege does not open someone else's personal template.
    assertDenied(MANAGER, "Only an owner", create(MINE, MANAGER, personal("Renamed")));
    assertDenied(MANAGER, "Only an owner", delete(MINE, MANAGER, SEARCH_TEMPLATE_KEY_ASPECT_NAME));
    assertAllowed(ALICE, delete(MINE, ALICE, SEARCH_TEMPLATE_KEY_ASPECT_NAME));
  }

  @Test
  public void testAnOwnerOrAManagerChangesAGlobalTemplate() {
    storeGlobal(SHARED, ALICE);
    assertAllowed(ALICE, create(SHARED, ALICE, global("Renamed")));
    assertAllowed(MANAGER, create(SHARED, MANAGER, global("Renamed")));
    assertDenied(BOB, "Only an owner or a holder", create(SHARED, BOB, global("Renamed")));
    assertDenied(
        BOB,
        "Only an owner or a holder",
        delete(SHARED, BOB, SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME));
  }

  @Test
  public void testALegacyTemplateWithNoTypeOrOwnersIsGlobal() {
    store(SHARED.toString(), body("Legacy", MATCH_ALL, null));
    assertAllowed(MANAGER, create(SHARED, MANAGER, body("Legacy", MATCH_ALL, null)));
    assertAllowed(MANAGER, owners(SHARED, MANAGER, MANAGER));
    assertDenied(
        BOB, "Only an owner or a holder", create(SHARED, BOB, body("Legacy", MATCH_ALL, null)));
    // No owner exists to take it back.
    assertDenied(MANAGER, "Only an owner can make", create(SHARED, MANAGER, personal("Legacy")));
  }

  @Test
  public void testOwnersComeFromWhatIsStored() {
    storePersonal(MINE, ALICE);
    // Bob names himself an owner and edits in one write: the stored owners decide.
    assertDenied(
        BOB, "Only an owner", owners(MINE, BOB, ALICE, BOB), create(MINE, BOB, personal("Mine")));
  }

  @Test
  public void testOwnersAreWrittenOnlyOnAnExistingTemplate() {
    assertDenied(BOB, "existing search template", owners(MINE, BOB, BOB));
    storePersonal(MINE, ALICE);
    assertAllowed(ALICE, owners(MINE, ALICE, ALICE, BOB));
    assertDenied(BOB, "Only an owner", owners(MINE, BOB, BOB));
  }

  @Test
  public void testCoOwnersRemoveEachOther() {
    storePersonal(MINE, ALICE, BOB);
    // Bob removes Alice, who created it, and later himself once another owner remains.
    assertAllowed(BOB, owners(MINE, BOB, BOB));
    storePersonal(MINE, ALICE, BOB);
    assertAllowed(BOB, owners(MINE, BOB, ALICE));
    // The last owner cannot leave a personal template.
    assertDenied(BOB, "at least one user owner", owners(MINE, BOB));
    assertDenied(BOB, "keeps its owners", delete(MINE, BOB, OWNERSHIP_ASPECT_NAME));
    // A global template may end with no owners: managers still change it.
    storeGlobal(SHARED, ALICE);
    assertAllowed(ALICE, owners(SHARED, ALICE));
  }

  // --- Type ---

  @Test
  public void testMakingATemplateGlobalNeedsAnOwnerWithThePrivilege() {
    storePersonal(MINE, ALICE);
    assertDenied(ALICE, "requires an owner who holds", create(MINE, ALICE, global("Mine")));
    assertDenied(MANAGER, "Only an owner", create(MINE, MANAGER, global("Mine")));
    storePersonal(MINE, MANAGER);
    assertAllowed(MANAGER, create(MINE, MANAGER, global("Mine")));
  }

  @Test
  public void testAnOwnerTakesBackAGlobalTemplate() {
    storeGlobal(SHARED, ALICE);
    assertAllowed(ALICE, create(SHARED, ALICE, personal("Shared")));
    assertDenied(MANAGER, "Only an owner can make", create(SHARED, MANAGER, personal("Shared")));
  }

  @Test
  public void testTakingBackAGlobalTemplateKeepsItsOwners() {
    storeGlobal(SHARED, ALICE);
    // An owner may remove a global template's owners, but not in the write that makes it personal
    assertDenied(
        ALICE,
        "at least one user owner",
        create(SHARED, ALICE, personal("Shared")),
        delete(SHARED, ALICE, OWNERSHIP_ASPECT_NAME));
    assertAllowed(ALICE, delete(SHARED, ALICE, OWNERSHIP_ASPECT_NAME));
  }

  @Test
  public void testTypeIsNotClearedOrPatched() {
    storePersonal(MINE, ALICE);
    assertDenied(ALICE, "cannot be cleared", create(MINE, ALICE, body("Mine", MATCH_ALL, null)));
    for (JsonPatch guarded :
        List.of(
            Json.createPatchBuilder().replace("/type", "GLOBAL").build(),
            Json.createPatchBuilder().remove("/type").build(),
            Json.createPatchBuilder().replace("/editable", false).build(),
            Json.createPatchBuilder().move("/type", "/description").build())) {
      assertDenied(ALICE, "with a full write", patch(MINE, ALICE, guarded));
    }
    assertAllowed(
        ALICE, patch(MINE, ALICE, Json.createPatchBuilder().add("/description", "x").build()));
    assertDenied(
        BOB,
        "Only an owner",
        patch(MINE, BOB, Json.createPatchBuilder().add("/description", "x").build()));
  }

  // --- Sessions ---

  @Test
  public void testTheSystemIsNotCheckedAndAMissingSessionIsDenied() {
    storePersonal(MINE, ALICE);
    ChangeMCP write = create(MINE, BOB, personal("Mine"));
    SearchTemplateValidator validator = templateValidator();
    assertTrue(
        validator
            .validateProposed(opContext, List.of(write), referrers(), opContext)
            .findAny()
            .isEmpty());
    OperationContext bob = user(BOB);
    assertTrue(
        validator
            .validateProposed(bob, List.of(write), referrers(), null)
            .anyMatch(e -> e.getMessage().contains("No authentication details")));
  }

  // --- References ---

  @Test
  public void testATemplateReferencesOnlyGlobalTemplates() {
    storePersonal(MINE, ALICE);
    storeGlobal(SHARED, ALICE);
    SearchTemplateProperties child = personal("Child");
    child.setParent(MINE);
    assertPreCommitDenied(
        "references personal search template", OTHER, child, owners(OTHER, SYSTEM, ALICE));

    SearchTemplateProperties ranked = global("Ranked");
    ranked.setRanking(new SearchTemplateRanking().setTemplate(MINE.toString()));
    assertPreCommitDenied("references personal search template", OTHER, ranked);

    SearchTemplateProperties routed = bodyWithRoute("^x$", MINE.toString());
    routed.setType(SearchTemplateType.GLOBAL);
    assertPreCommitDenied("references personal search template", OTHER, routed);

    SearchTemplateProperties sharedChild = global("Shared child");
    sharedChild.setParent(SHARED);
    assertTrue(preCommit(change(OTHER, sharedChild)).isEmpty());
  }

  @Test
  public void testASystemTemplateIsNeverPersonal() {
    assertPreCommitDenied(
        "cannot be PERSONAL",
        UrnUtils.getUrn(SEARCH_TEMPLATE_FULLTEXT_URN),
        personal("Fulltext").setEditable(false),
        owners(UrnUtils.getUrn(SEARCH_TEMPLATE_FULLTEXT_URN), SYSTEM, ALICE));
  }

  @Test
  public void testARestateIsNotChecked() {
    storePersonal(MINE, ALICE);
    SearchTemplateProperties child = global("Child");
    child.setParent(MINE);
    ChangeMCP restate = change(OTHER, child);
    when(restate.getChangeType()).thenReturn(ChangeType.RESTATE);
    // The registered validator covers RESTATE; the fixture's config does not.
    SearchTemplateValidator validator = templateValidator();
    validator.setConfig(
        pluginConfig(
            SearchTemplateValidator.class.getName(),
            List.of("CREATE", "CREATE_ENTITY", "DELETE", "UPDATE", "UPSERT", "PATCH", "RESTATE")));
    assertTrue(
        validator
            .validatePreCommit(opContext, List.of(restate), referrers())
            .noneMatch(e -> e.getMessage().contains("personal")));
    // Any caller can send a restate; only the system's is trusted.
    OperationContext bob = user(BOB);
    assertTrue(
        validator
            .validatePreCommit(bob, List.of(restate), referrers())
            .anyMatch(e -> e.getMessage().contains("references personal search template")));
  }

  // --- Referrers ---

  @Test
  public void testTakeBackIsRefusedWhileAReferrerWouldBreak() {
    storeGlobal(SHARED, ALICE);
    SearchTemplateProperties child = global("Child");
    child.setParent(SHARED);
    store(OTHER.toString(), child);
    ownerships.put(OTHER, ownership(BOB));
    List<AspectValidationException> refused = preCommit(takeBack(SHARED));
    assertTrue(message(refused).contains(OTHER.toString()), message(refused));
    assertTrue(message(refused).contains(BOB.toString()), message(refused));

    // The same batch drops the reference: allowed.
    assertTrue(preCommit(takeBack(SHARED), change(OTHER, global("Child"))).isEmpty());
  }

  @Test
  public void testTakeBackKeepsTheOwnersOwnPersonalViews() {
    storeGlobal(SHARED, ALICE);
    Urn alicesView = view("alices", DataHubViewType.PERSONAL, ALICE, SHARED);
    assertTrue(preCommit(takeBack(SHARED)).isEmpty());

    Urn bobsView = view("bobs", DataHubViewType.PERSONAL, BOB, SHARED);
    Urn globalView = view("global", DataHubViewType.GLOBAL, ALICE, SHARED);
    String refused = message(preCommit(takeBack(SHARED)));
    assertTrue(refused.contains(bobsView.toString()), refused);
    assertTrue(refused.contains(globalView.toString()), refused);
    assertFalse(refused.contains(alicesView.toString()), refused);
  }

  @Test
  public void testDeleteIsRefusedWhileAnythingReferencesTheTemplate() {
    storeGlobal(SHARED, ALICE);
    Urn bobsView = view("bobs", DataHubViewType.PERSONAL, BOB, SHARED);
    SearchTemplateValidator validator = templateValidator();
    ChangeMCP delete = delete(SHARED, SYSTEM, SEARCH_TEMPLATE_KEY_ASPECT_NAME);
    String refused =
        message(
            validator
                .validateProposed(opContext, List.of(delete), referrers(), opContext)
                .toList());
    assertTrue(refused.contains("Cannot delete"), refused);
    assertTrue(refused.contains("view " + bobsView), refused);
    assertTrue(refused.contains(BOB.toString()), refused);

    views.clear();
    SearchTemplateProperties ranked = global("Ranked");
    ranked.setRanking(new SearchTemplateRanking().setTemplate(SHARED.toString()));
    store(OTHER.toString(), ranked);
    assertTrue(
        message(
                validator
                    .validateProposed(opContext, List.of(delete), referrers(), opContext)
                    .toList())
            .contains(OTHER.toString()));
    ChangeMCP deleteReferrer = delete(OTHER, SYSTEM, SEARCH_TEMPLATE_KEY_ASPECT_NAME);
    assertTrue(
        validator
            .validateProposed(opContext, List.of(delete, deleteReferrer), referrers(), opContext)
            .findAny()
            .isEmpty());
  }

  @Test
  public void testTheRefusalCountsReferrersPastTheNamedOnes() {
    storeGlobal(SHARED, ALICE);
    for (int i = 0; i < 25; i++) {
      view("v" + i, DataHubViewType.GLOBAL, ALICE, SHARED);
    }
    String refused =
        message(
            templateValidator()
                .validateProposed(
                    opContext,
                    List.of(delete(SHARED, SYSTEM, SEARCH_TEMPLATE_KEY_ASPECT_NAME)),
                    referrers(),
                    opContext)
                .toList());
    assertTrue(refused.contains("and 5 more"), refused);
  }

  @Test
  public void testDeletingAReferrersOwnersDoesNotClearIt() {
    storeGlobal(SHARED, ALICE);
    SearchTemplateProperties ranked = global("Ranked");
    ranked.setRanking(new SearchTemplateRanking().setTemplate(SHARED.toString()));
    store(OTHER.toString(), ranked);
    ownerships.put(OTHER, ownership(ALICE));
    String refused =
        message(
            templateValidator()
                .validateProposed(
                    opContext,
                    List.of(
                        delete(SHARED, SYSTEM, SEARCH_TEMPLATE_KEY_ASPECT_NAME),
                        delete(OTHER, SYSTEM, OWNERSHIP_ASPECT_NAME)),
                    referrers(),
                    opContext)
                .toList());
    assertTrue(refused.contains(OTHER.toString()), refused);
  }

  @Test
  public void testAPersonalTemplateIsNotCreatedWhereReferrersStillPoint() {
    // A global View still names a template the index had not dropped when it was deleted
    Urn globalView = view("global", DataHubViewType.GLOBAL, BOB, MINE);
    ownerships.put(MINE, ownership(ALICE));
    String refused = message(preCommit(change(MINE, personal("Mine"))));
    assertTrue(refused.contains(globalView.toString()), refused);
  }

  @Test
  public void testReferrersPastThePageBlockATakeBack() {
    storeGlobal(SHARED, ALICE);
    // Alice's own personal Views do not block, but the check reads only the first 100 of them
    for (int i = 0; i <= 100; i++) {
      view("alices" + i, DataHubViewType.PERSONAL, ALICE, SHARED);
    }
    assertFalse(preCommit(takeBack(SHARED)).isEmpty());
  }

  // --- Stamps ---

  @Test
  public void testReferencedTemplatesIsComputedOnEveryWrite() {
    SearchTemplateProperties child = global("Child");
    child.setParent(SHARED);
    child.setRanking(new SearchTemplateRanking().setTemplate(OTHER.toString()));
    child.setReferencedTemplates(new UrnArray(List.of(MINE)));
    ChangeMCP write = change(OTHER, child);
    assertTrue(SearchTemplateStamps.apply(write, child));
    assertEquals(List.copyOf(child.getReferencedTemplates()), List.of(SHARED, OTHER));
    assertFalse(SearchTemplateStamps.apply(write, child));
    assertEquals(SearchTemplateWriteRules.references(child), Set.of(SHARED, OTHER));
  }

  // --- Helpers ---

  private void assertAllowed(Urn actor, ChangeMCP... items) {
    List<AspectValidationException> errors = validate(actor, items);
    assertTrue(errors.isEmpty(), String.valueOf(errors));
  }

  private void assertDenied(Urn actor, String reason, ChangeMCP... items) {
    String errors = message(validate(actor, items));
    assertTrue(errors.contains(reason), errors);
  }

  private void assertPreCommitDenied(
      String reason, Urn urn, SearchTemplateProperties properties, ChangeMCP... others) {
    List<ChangeMCP> changes = new ArrayList<>(List.of(others));
    changes.add(change(urn, properties));
    String errors = message(preCommit(changes.toArray(ChangeMCP[]::new)));
    assertTrue(errors.contains(reason), errors);
  }

  /** Both validation phases with {@code actor}'s session, as an API write runs them. */
  private List<AspectValidationException> validate(Urn actor, ChangeMCP... items) {
    OperationContext session = user(actor);
    List<ChangeMCP> batch = List.of(items);
    SearchTemplateValidator validator = templateValidator();
    List<AspectValidationException> errors =
        validator
            .validateProposed(session, batch, referrers(), session)
            .collect(Collectors.toCollection(ArrayList::new));
    validator.validatePreCommit(session, batch, referrers()).forEach(errors::add);
    return errors;
  }

  private List<AspectValidationException> preCommit(ChangeMCP... changes) {
    return templateValidator().validatePreCommit(opContext, List.of(changes), referrers()).toList();
  }

  private static String message(List<AspectValidationException> errors) {
    return errors.stream()
        .map(AspectValidationException::getMessage)
        .collect(Collectors.joining(" | "));
  }

  private OperationContext user(Urn actor) {
    return TestOperationContexts.userContextNoSearchAuthorization(AUTHORIZER, actor, registry);
  }

  /** Finds templates by their own references and Views by their template, from what is stored. */
  private RetrieverContext referrers() {
    SearchRetriever search =
        (entities, filters, scrollId, count, sortCriteria, searchFlags) -> {
          Criterion criterion = criterion(filters);
          SearchEntityArray found = new SearchEntityArray();
          if (criterion != null) {
            Urn target = UrnUtils.getUrn(criterion.getValues().get(0));
            if (entities.contains(DATAHUB_VIEW_ENTITY_NAME)) {
              views.forEach(
                  (urn, info) -> {
                    if (target.equals(info.getDefinition().getSearchTemplate())) {
                      found.add(new SearchEntity().setEntity(urn));
                    }
                  });
            } else {
              stored.forEach(
                  (urn, properties) -> {
                    boolean match =
                        "parent".equals(criterion.getField())
                            ? target.equals(properties.getParent())
                            : SearchTemplateWriteRules.references(properties).contains(target);
                    if (match) {
                      found.add(new SearchEntity().setEntity(urn));
                    }
                  });
            }
          }
          long total = found.size();
          SearchEntityArray page = new SearchEntityArray(found.stream().limit(count).toList());
          return new ScrollResult()
              .setEntities(page)
              .setNumEntities((int) total)
              .setPageSize(page.size());
        };
    return RetrieverContext.builder()
        .graphRetriever(GraphRetriever.EMPTY)
        .searchRetriever(search)
        .cachingAspectRetriever(retriever)
        .build();
  }

  private static Criterion criterion(Filter filters) {
    if (filters == null || !filters.hasOr()) {
      return null;
    }
    for (ConjunctiveCriterion conjunction : filters.getOr()) {
      for (Criterion criterion : conjunction.getAnd()) {
        return criterion;
      }
    }
    return null;
  }

  private void storePersonal(Urn urn, Urn... owners) {
    store(urn.toString(), personal(urn.getId()));
    ownerships.put(urn, ownership(owners));
  }

  private void storeGlobal(Urn urn, Urn... owners) {
    store(urn.toString(), global(urn.getId()));
    ownerships.put(urn, ownership(owners));
  }

  private Urn view(String id, DataHubViewType type, Urn creator, Urn template) {
    Urn urn = UrnUtils.getUrn("urn:li:dataHubView:" + id);
    views.put(
        urn,
        new DataHubViewInfo()
            .setName(id)
            .setType(type)
            .setDefinition(
                new DataHubViewDefinition()
                    .setEntityTypes(new StringArray())
                    .setFilter(new Filter())
                    .setSearchTemplate(template))
            .setCreated(new AuditStamp().setActor(creator).setTime(0L))
            .setLastModified(new AuditStamp().setActor(creator).setTime(0L)));
    return urn;
  }

  /** The pre-commit change that makes a stored global template personal. */
  private ChangeMCP takeBack(Urn urn) {
    ChangeMCP change = change(urn, personal(urn.getId()));
    SearchTemplateProperties previous = stored.get(urn);
    when(change.getPreviousRecordTemplate()).thenReturn(previous);
    return change;
  }

  private static SearchTemplateProperties personal(String name) {
    return body(name, MATCH_ALL, null).setType(SearchTemplateType.PERSONAL);
  }

  private static SearchTemplateProperties global(String name) {
    return body(name, MATCH_ALL, null).setType(SearchTemplateType.GLOBAL);
  }

  private static Ownership ownership(Urn... owners) {
    return new Ownership()
        .setOwners(
            new OwnerArray(
                Stream.of(owners)
                    .map(
                        owner -> new Owner().setOwner(owner).setType(OwnershipType.TECHNICAL_OWNER))
                    .toList()));
  }

  private static ChangeMCP create(Urn urn, Urn actor, SearchTemplateProperties properties) {
    return item(urn, actor, ChangeType.UPSERT, properties);
  }

  private static ChangeMCP owners(Urn urn, Urn actor, Urn... owners) {
    return aspectItem(urn, actor, ChangeType.UPSERT, OWNERSHIP_ASPECT_NAME, ownership(owners));
  }

  private static ChangeMCP delete(Urn urn, Urn actor, String aspect) {
    return aspectItem(urn, actor, ChangeType.DELETE, aspect, null);
  }

  private static ChangeMCP aspectItem(
      Urn urn, Urn actor, ChangeType changeType, String aspect, RecordTemplate record) {
    ChangeMCP item = mock(ChangeMCP.class);
    when(item.getUrn()).thenReturn(urn);
    when(item.getAspectName()).thenReturn(aspect);
    when(item.getChangeType()).thenReturn(changeType);
    when(item.getAuditStamp()).thenReturn(new AuditStamp().setTime(5L).setActor(actor));
    when(item.getRecordTemplate()).thenReturn(record);
    return item;
  }

  /** A patch of a template's properties; {@link PatchMCP} carries the parsed operations. */
  private static ChangeMCP patch(Urn urn, Urn actor, JsonPatch patch) {
    PatchMCP item = mock(PatchMCP.class, withSettings().extraInterfaces(ChangeMCP.class));
    when(item.getUrn()).thenReturn(urn);
    when(item.getAspectName()).thenReturn(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME);
    when(item.getChangeType()).thenReturn(ChangeType.PATCH);
    when(item.getAuditStamp()).thenReturn(new AuditStamp().setTime(5L).setActor(actor));
    when(item.getPatch()).thenReturn(patch);
    return (ChangeMCP) item;
  }
}
