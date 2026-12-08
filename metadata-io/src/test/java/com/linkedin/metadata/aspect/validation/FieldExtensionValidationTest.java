package com.linkedin.metadata.aspect.validation;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.context.OperationFingerprint;
import com.linkedin.assertion.AssertionInfo;
import com.linkedin.assertion.AssertionType;
import com.linkedin.assertion.CustomAssertionInfo;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.dataproduct.DataProductAssociation;
import com.linkedin.dataproduct.DataProductAssociationArray;
import com.linkedin.dataproduct.DataProductProperties;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.patch.template.AspectTemplateEngine;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.entity.validation.ValidationApiUtils;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.EventSpec;
import com.linkedin.metadata.models.PartialEntitySpec;
import com.linkedin.metadata.models.annotation.EntityAnnotation;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistryException;
import com.linkedin.metadata.models.registry.MergedEntityRegistry;
import com.linkedin.metadata.models.registry.config.FieldExtension;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import org.testng.annotations.Test;

/**
 * A plugin registry's field extensions let a standard aspect's URN field reference an entity type
 * the plugin defines, through both write-path checks: {@code @UrnValidation} ({@link
 * UrnAnnotationValidator}) and the {@code @Relationship} destination check ({@link
 * ValidationApiUtils}). Without the extension both still refuse it.
 */
public class FieldExtensionValidationTest {

  private static final String PLUGIN_ENTITY = "myPluginEntity";
  private static final Urn PLUGIN_URN = UrnUtils.getUrn("urn:li:myPluginEntity:thing");
  private static final Urn ASSERTION_URN = UrnUtils.getUrn("urn:li:assertion:test-assertion");
  private static final Urn PRODUCT_URN = UrnUtils.getUrn("urn:li:dataProduct:test-product");
  private static final Urn USER_URN = UrnUtils.getUrn("urn:li:corpuser:testUser");

  private static final List<FieldExtension> EXTENSIONS =
      List.of(
          new FieldExtension("assertionInfo", "/customAssertion/entity", List.of(PLUGIN_ENTITY)),
          new FieldExtension(
              "dataProductProperties", "/assets/*/destinationUrn", List.of(PLUGIN_ENTITY)));

  @Test
  public void testCustomAssertionOnPluginEntityIsAccepted() throws EntityRegistryException {
    assertTrue(validateAssertion(registry(EXTENSIONS), customAssertionOn(PLUGIN_URN)).isEmpty());
  }

  @Test
  public void testCustomAssertionOnPluginEntityIsRefusedWithoutExtension()
      throws EntityRegistryException {
    List<AspectValidationException> errors =
        validateAssertion(registry(List.of()), customAssertionOn(PLUGIN_URN));

    assertEquals(errors.size(), 1);
    assertTrue(errors.get(0).getMessage().contains("Invalid URN entity type"));
  }

  @Test
  public void testExtensionDoesNotAcceptOtherTypes() throws EntityRegistryException {
    List<AspectValidationException> errors =
        validateAssertion(registry(EXTENSIONS), customAssertionOn(USER_URN));

    assertEquals(errors.size(), 1);
    assertTrue(errors.get(0).getMessage().contains("[dataset, myPluginEntity]"));
  }

  @Test
  public void testDataProductAssetOfPluginEntityIsAccepted() throws EntityRegistryException {
    // Throws when the asset's type is not a valid destination of the relationship.
    validateProduct(registry(EXTENSIONS), productWithAsset(PLUGIN_URN));
  }

  @Test
  public void testDataProductAssetOfPluginEntityIsRefusedWithoutExtension()
      throws EntityRegistryException {
    EntityRegistry registry = registry(List.of());

    ValidationException thrown =
        expectThrows(
            ValidationException.class,
            () -> validateProduct(registry, productWithAsset(PLUGIN_URN)));
    assertTrue(thrown.getMessage().contains("is not a valid destination"));
  }

  private static AssertionInfo customAssertionOn(Urn entity) {
    return new AssertionInfo()
        .setType(AssertionType.CUSTOM)
        .setCustomAssertion(new CustomAssertionInfo().setType("my-check").setEntity(entity));
  }

  private static DataProductProperties productWithAsset(Urn asset) {
    return new DataProductProperties()
        .setAssets(
            new DataProductAssociationArray(new DataProductAssociation().setDestinationUrn(asset)));
  }

  private static List<AspectValidationException> validateAssertion(
      EntityRegistry registry, AssertionInfo assertionInfo) {
    UrnAnnotationValidator validator = new UrnAnnotationValidator();
    validator.setConfig(
        AspectPluginConfig.builder()
            .className(UrnAnnotationValidator.class.getName())
            .enabled(true)
            .supportedOperations(List.of("UPSERT"))
            .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
            .build());
    BatchItem item = mock(BatchItem.class);
    when(item.getUrn()).thenReturn(ASSERTION_URN);
    when(item.getAspectSpec())
        .thenReturn(registry.getEntitySpec("assertion").getAspectSpec("assertionInfo"));
    when(item.getRecordTemplate()).thenReturn(assertionInfo);
    return validator
        .validateProposedAspects(
            OperationFingerprint.EMPTY, List.of(item), retrieverContext(retriever(registry)))
        .collect(Collectors.toList());
  }

  private static void validateProduct(EntityRegistry registry, RecordTemplate properties) {
    EntitySpec dataProduct = registry.getEntitySpec("dataProduct");
    ValidationApiUtils.validateWrittenRecordTemplate(
        dataProduct,
        dataProduct.getAspectSpec("dataProductProperties"),
        PRODUCT_URN,
        properties,
        retriever(registry));
  }

  private static AspectRetriever retriever(EntityRegistry registry) {
    AspectRetriever retriever = mock(AspectRetriever.class);
    when(retriever.getEntityRegistry()).thenReturn(registry);
    when(retriever.entityExists(any(OperationFingerprint.class), any()))
        .thenReturn(Collections.emptyMap());
    return retriever;
  }

  private static RetrieverContext retrieverContext(AspectRetriever retriever) {
    RetrieverContext context = mock(RetrieverContext.class);
    when(context.getAspectRetriever()).thenReturn(retriever);
    return context;
  }

  /** The standard registry with a plugin that defines {@code myPluginEntity}. */
  private static EntityRegistry registry(List<FieldExtension> extensions)
      throws EntityRegistryException {
    MergedEntityRegistry registry =
        (MergedEntityRegistry) TestOperationContexts.constructNewEntityRegistry();
    // Any single-part key aspect will do for the plugin's entity.
    AspectSpec keyAspect = registry.getEntitySpec("dataPlatform").getKeyAspectSpec();
    EntitySpec pluginEntity =
        new PartialEntitySpec(
            List.of(keyAspect), new EntityAnnotation(PLUGIN_ENTITY, keyAspect.getName()));
    return registry.apply(pluginRegistry(pluginEntity, extensions));
  }

  private static EntityRegistry pluginRegistry(
      EntitySpec entitySpec, List<FieldExtension> extensions) {
    Map<String, EntitySpec> entitySpecs = Map.of(entitySpec.getName().toLowerCase(), entitySpec);
    return new EntityRegistry() {
      @Nonnull
      @Override
      public EntitySpec getEntitySpec(@Nonnull String entityName) {
        return entitySpecs.get(entityName.toLowerCase());
      }

      @Nonnull
      @Override
      public EventSpec getEventSpec(@Nonnull String eventName) {
        throw new IllegalArgumentException(eventName);
      }

      @Nonnull
      @Override
      public Map<String, EntitySpec> getEntitySpecs() {
        return entitySpecs;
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
