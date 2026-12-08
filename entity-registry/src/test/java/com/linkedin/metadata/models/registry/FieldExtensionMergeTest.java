package com.linkedin.metadata.models.registry;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.metadata.aspect.patch.template.AspectTemplateEngine;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.DataSchemaFactory;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.EventSpec;
import com.linkedin.metadata.models.registry.config.FieldExtension;
import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import org.testng.annotations.Test;

/**
 * A plugin registry's {@code fieldExtensions} widen the entity types a standard URN field takes.
 */
public class FieldExtensionMergeTest {

  private static final String ASSERTION_ENTITY = "/customAssertion/entity";
  private static final String ASSERTION_FIELD = "/customAssertion/field";
  private static final String PRODUCT_ASSETS = "/assets/*/destinationUrn";

  private static final String BASE_YAML =
      """
      id: base-registry
      entities:
        - name: dataset
          keyAspect: datasetKey
          aspects:
            - status
        - name: schemaField
          keyAspect: schemaFieldKey
          aspects:
            - status
        - name: assertion
          keyAspect: assertionKey
          aspects:
            - assertionInfo
        - name: dataProduct
          keyAspect: dataProductKey
          aspects:
            - dataProductProperties
      """;

  @Test
  public void testExtensionWidensRelationshipAndUrnValidation()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = base().apply(loadPlugin());

    AspectSpec assertionInfo = merged.getEntitySpec("assertion").getAspectSpec("assertionInfo");
    assertEquals(
        destinations(assertionInfo, ASSERTION_ENTITY), List.of("dataset", "myPluginEntity"));
    assertEquals(urnTypes(assertionInfo, ASSERTION_ENTITY), List.of("dataset", "myPluginEntity"));
    // Other fields of the aspect keep their declared types.
    assertEquals(destinations(assertionInfo, ASSERTION_FIELD), List.of("schemaField"));
    assertEquals(urnTypes(assertionInfo, ASSERTION_FIELD), List.of("schemaField"));
    // The registry's aspect map carries the same extended spec.
    assertSame(merged.getAspectSpecs().get("assertionInfo"), assertionInfo);

    AspectSpec productProperties =
        merged.getEntitySpec("dataProduct").getAspectSpec("dataProductProperties");
    assertTrue(destinations(productProperties, PRODUCT_ASSETS).contains("dataset"));
    assertTrue(destinations(productProperties, PRODUCT_ASSETS).contains("myPluginEntity"));
  }

  @Test
  public void testNoExtensionsLeavesSpecsUnchanged() throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = base();
    AspectSpec before = merged.getEntitySpec("assertion").getAspectSpec("assertionInfo");

    merged.apply(registryOf(List.of()));

    assertSame(merged.getEntitySpec("assertion").getAspectSpec("assertionInfo"), before);
    assertEquals(destinations(before, ASSERTION_ENTITY), List.of("dataset"));
  }

  @Test
  public void testApplyingAgainAddsNoDuplicates() throws Exception, EntityRegistryException {
    EntityRegistry extension =
        registryOf(
            List.of(new FieldExtension("assertionInfo", ASSERTION_ENTITY, List.of("dataProduct"))));
    MergedEntityRegistry merged = base().apply(extension);
    merged.apply(extension);

    AspectSpec assertionInfo = merged.getEntitySpec("assertion").getAspectSpec("assertionInfo");
    assertEquals(destinations(assertionInfo, ASSERTION_ENTITY), List.of("dataset", "dataProduct"));
  }

  @Test
  public void testTwoRegistriesExtendingOneFieldAccumulate()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged =
        base()
            .apply(
                registryOf(
                    List.of(
                        new FieldExtension(
                            "assertionInfo", ASSERTION_ENTITY, List.of("dataProduct")))))
            .apply(loadPlugin());

    AspectSpec assertionInfo = merged.getEntitySpec("assertion").getAspectSpec("assertionInfo");
    assertEquals(
        urnTypes(assertionInfo, ASSERTION_ENTITY),
        List.of("dataset", "dataProduct", "myPluginEntity"));
  }

  @Test
  public void testEntityTypeIsSpelledAsTheRegistryNamesIt()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged =
        base()
            .apply(
                registryOf(
                    List.of(
                        new FieldExtension(
                            "assertionInfo", ASSERTION_ENTITY, List.of("DATAPRODUCT")))));

    AspectSpec assertionInfo = merged.getEntitySpec("assertion").getAspectSpec("assertionInfo");
    assertEquals(urnTypes(assertionInfo, ASSERTION_ENTITY), List.of("dataset", "dataProduct"));
  }

  @Test
  public void testUnknownEntityTypeFailsAndLeavesRegistryUnchanged()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = base();
    AspectSpec before = merged.getEntitySpec("assertion").getAspectSpec("assertionInfo");

    EntityRegistryException thrown =
        expectThrows(
            EntityRegistryException.class,
            () ->
                merged.apply(
                    registryOf(
                        List.of(
                            new FieldExtension(
                                "assertionInfo", ASSERTION_ENTITY, List.of("notAnEntity"))))));

    assertTrue(thrown.getMessage().contains("notAnEntity"));
    assertSame(merged.getEntitySpec("assertion").getAspectSpec("assertionInfo"), before);
    assertSame(merged.getAspectSpecs().get("assertionInfo"), before);
  }

  @Test
  public void testPathWithoutUrnFieldFailsAndNamesTheFields()
      throws Exception, EntityRegistryException {
    EntityRegistryException thrown =
        expectThrows(
            EntityRegistryException.class,
            () ->
                base()
                    .apply(
                        registryOf(
                            List.of(
                                new FieldExtension(
                                    "assertionInfo", "/description", List.of("dataProduct"))))));

    assertTrue(thrown.getMessage().contains("/description"));
    assertTrue(thrown.getMessage().contains(ASSERTION_ENTITY));
  }

  @Test
  public void testUnknownAspectFails() {
    EntityRegistryException thrown =
        expectThrows(
            EntityRegistryException.class,
            () ->
                base()
                    .apply(
                        registryOf(
                            List.of(
                                new FieldExtension(
                                    "notAnAspect", ASSERTION_ENTITY, List.of("dataProduct"))))));

    assertTrue(thrown.getMessage().contains("notAnAspect"));
  }

  @Test
  public void testIncompleteExtensionFails() {
    expectThrows(
        EntityRegistryException.class,
        () ->
            base()
                .apply(
                    registryOf(
                        List.of(
                            new FieldExtension("assertionInfo", ASSERTION_ENTITY, List.of())))));
  }

  private static MergedEntityRegistry base() throws EntityRegistryException {
    return new MergedEntityRegistry(
        new ConfigEntityRegistry(new ByteArrayInputStream(BASE_YAML.getBytes())));
  }

  private static PatchEntityRegistry loadPlugin() throws Exception, EntityRegistryException {
    Path pluginLocation =
        Paths.get(
            TestConstants.BASE_DIRECTORY
                + "/"
                + TestConstants.TEST_REGISTRY
                + "/"
                + TestConstants.TEST_VERSION.toString());
    return new PatchEntityRegistry(
        DataSchemaFactory.withCustomClasspath(pluginLocation),
        DataSchemaFactory.getClassLoader(pluginLocation).stream().toList(),
        Paths.get("src/test/resources/test-entity-registry-plugin-field-extensions.yml"),
        TestConstants.TEST_REGISTRY,
        TestConstants.TEST_VERSION,
        null);
  }

  private static List<String> destinations(AspectSpec spec, String path) {
    return spec.getRelationshipFieldSpecMap().get(path).getValidDestinationTypes();
  }

  private static List<String> urnTypes(AspectSpec spec, String path) {
    return spec.getUrnValidationFieldSpecMap()
        .get(path)
        .getUrnValidationAnnotation()
        .getEntityTypes();
  }

  /** A registry with no entities that only declares field extensions. */
  private static EntityRegistry registryOf(List<FieldExtension> extensions) {
    return new EntityRegistry() {
      @Nonnull
      @Override
      public EntitySpec getEntitySpec(@Nonnull String entityName) {
        throw new IllegalArgumentException(entityName);
      }

      @Nonnull
      @Override
      public EventSpec getEventSpec(@Nonnull String eventName) {
        throw new IllegalArgumentException(eventName);
      }

      @Nonnull
      @Override
      public Map<String, EntitySpec> getEntitySpecs() {
        return Collections.emptyMap();
      }

      @Nonnull
      @Override
      public Map<String, AspectSpec> getAspectSpecs() {
        return Collections.emptyMap();
      }

      @Nonnull
      @Override
      public Map<String, EventSpec> getEventSpecs() {
        return Collections.emptyMap();
      }

      @Nonnull
      @Override
      public AspectTemplateEngine getAspectTemplateEngine() {
        return new AspectTemplateEngine();
      }

      @Nonnull
      @Override
      public List<FieldExtension> getFieldExtensions() {
        return extensions;
      }
    };
  }
}
