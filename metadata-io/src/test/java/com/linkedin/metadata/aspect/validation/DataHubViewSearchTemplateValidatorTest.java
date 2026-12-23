package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.DATAHUB_VIEW_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATAHUB_VIEW_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateType;
import com.linkedin.view.DataHubViewDefinition;
import com.linkedin.view.DataHubViewInfo;
import com.linkedin.view.DataHubViewType;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DataHubViewSearchTemplateValidatorTest {
  private static final Urn ALICE = UrnUtils.getUrn("urn:li:corpuser:alice");
  private static final Urn BOB = UrnUtils.getUrn("urn:li:corpuser:bob");
  private static final Urn VIEW = UrnUtils.getUrn("urn:li:dataHubView:view");
  private static final Urn PERSONAL = UrnUtils.getUrn("urn:li:searchTemplate:personal");
  private static final Urn GLOBAL = UrnUtils.getUrn("urn:li:searchTemplate:global");
  private static final Urn FULLTEXT = UrnUtils.getUrn("urn:li:searchTemplate:fulltext");

  private final Map<Urn, Map<String, Aspect>> stored = new HashMap<>();
  private RetrieverContext retrieverContext;

  @BeforeMethod
  public void setup() {
    stored.clear();
    template(PERSONAL, SearchTemplateType.PERSONAL, ALICE);
    template(GLOBAL, SearchTemplateType.GLOBAL, BOB);
    template(FULLTEXT, null);
    AspectRetriever retriever = mock(AspectRetriever.class);
    when(retriever.getLatestAspectObjects(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Set<Urn> urns = invocation.getArgument(1);
              Map<Urn, Map<String, Aspect>> found = new HashMap<>();
              urns.forEach(urn -> found.put(urn, stored.getOrDefault(urn, Map.of())));
              return found;
            });
    retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getAspectRetriever()).thenReturn(retriever);
  }

  @Test
  public void testAnyViewNamesAGlobalOrSystemTemplate() {
    for (DataHubViewType type : DataHubViewType.values()) {
      if (type == DataHubViewType.$UNKNOWN) {
        continue;
      }
      assertAllowed(view(type, BOB, GLOBAL), null);
      assertAllowed(view(type, BOB, FULLTEXT), null);
    }
  }

  @Test
  public void testOnlyItsOwnersPersonalViewNamesAPersonalTemplate() {
    assertAllowed(view(DataHubViewType.PERSONAL, ALICE, PERSONAL), null);
    assertDenied(view(DataHubViewType.PERSONAL, BOB, PERSONAL), null, "cannot use personal");
    assertDenied(view(DataHubViewType.GLOBAL, ALICE, PERSONAL), null, "cannot use personal");
  }

  @Test
  public void testTheTemplateMustExistAndBeATemplate() {
    assertDenied(
        view(DataHubViewType.PERSONAL, ALICE, UrnUtils.getUrn("urn:li:searchTemplate:gone")),
        null,
        "does not exist");
    assertDenied(
        view(DataHubViewType.PERSONAL, ALICE, UrnUtils.getUrn("urn:li:corpuser:alice")),
        null,
        "not a search template");
  }

  @Test
  public void testAnUnchangedReferenceIsNotCheckedAgain() {
    // Alice is no longer an owner, but her View's reference was valid when written.
    template(PERSONAL, SearchTemplateType.PERSONAL, BOB);
    DataHubViewInfo before = view(DataHubViewType.PERSONAL, ALICE, PERSONAL);
    DataHubViewInfo renamed = view(DataHubViewType.PERSONAL, ALICE, PERSONAL).setName("Renamed");
    assertAllowed(renamed, before);
    // Making it global is a new reference to check.
    assertDenied(view(DataHubViewType.GLOBAL, ALICE, PERSONAL), before, "cannot use personal");
  }

  @Test
  public void testOnlyTheCreatorMayPointTheirViewAtTheirPersonalTemplate() {
    // Bob writes a View that claims Alice as its creator, to use Alice's personal template
    ChangeMCP forged = change(view(DataHubViewType.PERSONAL, ALICE, PERSONAL), null, BOB);
    String errors =
        validate(forged).stream()
            .map(AspectValidationException::getMessage)
            .collect(Collectors.joining(" | "));
    assertTrue(errors.contains("only when its creator writes it"), errors);
    // A global template may be named by any writer
    assertTrue(
        validate(change(view(DataHubViewType.PERSONAL, ALICE, GLOBAL), null, BOB)).isEmpty());
  }

  @Test
  public void testAViewIsCheckedAgainstATemplateChangedInTheSameBatch() {
    // Bob makes his global template personal while a new global View in the batch names it
    ChangeMCP view = change(view(DataHubViewType.GLOBAL, ALICE, GLOBAL), null);
    ChangeMCP takeBack =
        templateChange(
            GLOBAL,
            ChangeType.UPSERT,
            new SearchTemplateProperties().setName("global").setType(SearchTemplateType.PERSONAL));
    assertTrue(message(validate(view, takeBack)).contains("cannot use personal"));

    // Or deletes it while the View in the batch names it
    ChangeMCP delete = templateChange(GLOBAL, ChangeType.DELETE, null);
    when(delete.getAspectName()).thenReturn(SEARCH_TEMPLATE_KEY_ASPECT_NAME);
    assertTrue(message(validate(view, delete)).contains("does not exist"));
  }

  @Test
  public void testARestateIsNotChecked() {
    ChangeMCP restate = change(view(DataHubViewType.GLOBAL, ALICE, PERSONAL), null);
    when(restate.getChangeType()).thenReturn(ChangeType.RESTATE);
    assertTrue(validate(restate).isEmpty());
  }

  private void assertAllowed(DataHubViewInfo info, DataHubViewInfo previous) {
    List<AspectValidationException> errors = validate(change(info, previous));
    assertTrue(errors.isEmpty(), String.valueOf(errors));
  }

  private void assertDenied(DataHubViewInfo info, DataHubViewInfo previous, String reason) {
    String errors =
        validate(change(info, previous)).stream()
            .map(AspectValidationException::getMessage)
            .collect(Collectors.joining(" | "));
    assertTrue(errors.contains(reason), errors);
  }

  private List<AspectValidationException> validate(ChangeMCP... changes) {
    return new DataHubViewSearchTemplateValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(DataHubViewSearchTemplateValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of("UPSERT", "DELETE", "RESTATE"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DATAHUB_VIEW_ENTITY_NAME)
                            .aspectName(DATAHUB_VIEW_INFO_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(SEARCH_TEMPLATE_ENTITY_NAME)
                            .aspectName("*")
                            .build()))
                .build())
        .validatePreCommit(
            TestOperationContexts.systemContextNoSearchAuthorization(),
            List.of(changes),
            retrieverContext)
        .toList();
  }

  private static String message(List<AspectValidationException> errors) {
    return errors.stream()
        .map(AspectValidationException::getMessage)
        .collect(Collectors.joining(" | "));
  }

  private static ChangeMCP templateChange(
      Urn urn, ChangeType changeType, SearchTemplateProperties properties) {
    ChangeMCP change = mock(ChangeMCP.class);
    when(change.getUrn()).thenReturn(urn);
    when(change.getAspectName()).thenReturn(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME);
    when(change.getChangeType()).thenReturn(changeType);
    when(change.getRecordTemplate()).thenReturn(properties);
    when(change.getAuditStamp()).thenReturn(new AuditStamp().setActor(BOB).setTime(0L));
    return change;
  }

  private void template(Urn urn, SearchTemplateType type, Urn... owners) {
    SearchTemplateProperties properties = new SearchTemplateProperties().setName(urn.getId());
    if (type != null) {
      properties.setType(type);
    }
    Ownership ownership =
        new Ownership()
            .setOwners(
                new OwnerArray(
                    List.of(owners).stream()
                        .map(
                            owner ->
                                new Owner().setOwner(owner).setType(OwnershipType.TECHNICAL_OWNER))
                        .toList()));
    stored.put(
        urn,
        Map.of(
            SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME,
            new Aspect(properties.data()),
            OWNERSHIP_ASPECT_NAME,
            new Aspect(ownership.data())));
  }

  private static DataHubViewInfo view(DataHubViewType type, Urn creator, Urn template) {
    return new DataHubViewInfo()
        .setName("view")
        .setType(type)
        .setDefinition(
            new DataHubViewDefinition()
                .setEntityTypes(new StringArray())
                .setFilter(new Filter())
                .setSearchTemplate(template))
        .setCreated(new AuditStamp().setActor(creator).setTime(0L))
        .setLastModified(new AuditStamp().setActor(creator).setTime(0L));
  }

  private static ChangeMCP change(DataHubViewInfo info, DataHubViewInfo previous) {
    return change(info, previous, info.getCreated().getActor());
  }

  private static ChangeMCP change(DataHubViewInfo info, DataHubViewInfo previous, Urn writer) {
    ChangeMCP change = mock(ChangeMCP.class);
    when(change.getUrn()).thenReturn(VIEW);
    when(change.getAspectName()).thenReturn(DATAHUB_VIEW_INFO_ASPECT_NAME);
    when(change.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(change.getRecordTemplate()).thenReturn(info);
    when(change.getPreviousRecordTemplate()).thenReturn(previous);
    when(change.getAuditStamp()).thenReturn(new AuditStamp().setActor(writer).setTime(0L));
    return change;
  }
}
