package com.linkedin.metadata.search.elasticsearch.query.template;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.authorization.EntitySpec;
import com.datahub.authorization.config.ViewAuthorizationConfiguration;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.search.template.SearchTemplateDialect;
import com.linkedin.search.template.SearchTemplateProperties;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.metadata.exception.ActorAccessException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ForkJoinPool;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * A template a search request or its View names is read under the usual policies: with view
 * authorization on, a caller who may not read it may not search with it, on every API.
 */
public class SearchTemplateSelectionAccessTest {
  private static final String READABLE = "urn:li:searchTemplate:readable";
  private static final String UNREADABLE = "urn:li:searchTemplate:unreadable";
  private static final String SHIPPED = "urn:li:searchTemplate:light";
  private static final Authentication ALICE =
      new Authentication(new Actor(ActorType.USER, "alice"), "");

  /** Lets the caller read {@link #READABLE} and nothing else. */
  private static final Authorizer AUTHORIZER =
      new Authorizer() {
        @Override
        public AuthorizationResult authorize(AuthorizationRequest request) {
          boolean allowed =
              request
                  .getResourceSpec()
                  .map(EntitySpec::getEntity)
                  .filter(READABLE::equals)
                  .isPresent();
          return new AuthorizationResult(
              request,
              allowed ? AuthorizationResult.Type.ALLOW : AuthorizationResult.Type.DENY,
              null);
        }
      };

  private SearchTemplateFixtures.Harness harness;
  private SearchTemplateCoordinator coordinator;

  @BeforeMethod
  public void setup() {
    harness = new SearchTemplateFixtures.Harness();
    harness.setup();
    coordinator =
        new SearchTemplateCoordinator(
            harness.elastic(),
            null,
            harness.loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());
    harness.store(READABLE, template("Readable"));
    harness.store(UNREADABLE, template("Unreadable"));
  }

  @Test
  public void testACallerSearchesWithATemplateTheyMayRead() {
    SearchTemplateDryRender rendered = preview(named(user(true), READABLE));

    assertEquals(rendered.resolvedUrn(), READABLE);
  }

  @Test
  public void testACallerMayNotSearchWithATemplateTheyMayNotRead() {
    OperationContext request = named(user(true), UNREADABLE);

    expectThrows(ActorAccessException.class, () -> preview(request));
  }

  @Test
  public void testAViewsTemplateIsCheckedToo() {
    // Naming a template in a View checks no read, and a View is resolved without an access check
    OperationContext throughView =
        user(true)
            .withSearchFlags(flags -> flags.setFulltext(true))
            .withViewSearchTemplate(UrnUtils.getUrn(UNREADABLE));

    expectThrows(ActorAccessException.class, () -> preview(throughView));
  }

  @Test
  public void testASystemTemplateIsNotChecked() {
    harness.store(SHIPPED, template("Light").setEditable(false));

    assertEquals(preview(named(user(true), SHIPPED)).resolvedUrn(), SHIPPED);
  }

  @Test
  public void testASystemTemplateIsDecidedByEditableNotByName() {
    String locked = "urn:li:searchTemplate:lockedByEditable";
    harness.store(locked, template("Locked").setEditable(false));
    harness.store(SHIPPED, template("Light"));

    assertEquals(preview(named(user(true), locked)).resolvedUrn(), locked);
    // A shipped name stored editable is a user template like any other
    expectThrows(ActorAccessException.class, () -> preview(named(user(true), SHIPPED)));
  }

  @Test
  public void testNothingIsCheckedWithViewAuthorizationOffOrForTheSystem() {
    assertEquals(preview(named(user(false), UNREADABLE)).resolvedUrn(), UNREADABLE);
    assertEquals(preview(named(system(true), UNREADABLE)).resolvedUrn(), UNREADABLE);
  }

  private SearchTemplateDryRender preview(OperationContext request) {
    return coordinator.preview(request, "orders", List.of("dataset"), false, null);
  }

  private OperationContext named(OperationContext context, String template) {
    return context.withSearchFlags(
        flags -> flags.setFulltext(true).setSearchTemplate(UrnUtils.getUrn(template)));
  }

  private OperationContext user(boolean viewAuthorization) {
    return system(viewAuthorization).asSession(RequestContext.TEST, AUTHORIZER, ALICE);
  }

  /** The harness context with view authorization on or off; every entity type is restricted. */
  private OperationContext system(boolean viewAuthorization) {
    OperationContext base = harness.opContext;
    return base.toBuilder()
        .operationContextConfig(
            base.getOperationContextConfig().toBuilder()
                .viewAuthorizationConfiguration(
                    ViewAuthorizationConfiguration.builder()
                        .enabled(viewAuthorization)
                        .effectiveUnrestrictedEntityTypes(Set.of())
                        .build())
                .build())
        .build(base.getSessionActorContext(), false)
        .withSearchTemplateRuntime(coordinator);
  }

  private static SearchTemplateProperties template(String name) {
    SearchTemplateProperties properties = new SearchTemplateProperties();
    properties.setName(name);
    properties.setDialect(SearchTemplateDialect.ELASTICSEARCH);
    properties.setEditable(true);
    properties.setCapabilities(new StringArray("keyword"));
    properties.setQuery("{ \"match_all\": {} }");
    return properties;
  }
}
