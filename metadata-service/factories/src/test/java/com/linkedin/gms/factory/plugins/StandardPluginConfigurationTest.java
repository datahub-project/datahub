package com.linkedin.gms.factory.plugins;

import static org.testng.Assert.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.metadata.aliases.sideeffects.AliasesSideEffect;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutatorChain;
import com.linkedin.metadata.aspect.hooks.FieldPathMutator;
import com.linkedin.metadata.aspect.hooks.IgnoreUnknownMutator;
import com.linkedin.metadata.aspect.hooks.OwnershipOwnerTypes;
import com.linkedin.metadata.aspect.plugins.hooks.MCPSideEffect;
import com.linkedin.metadata.aspect.plugins.hooks.MutationHook;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.validation.*;
import com.linkedin.metadata.config.DataHubConfiguration;
import com.linkedin.metadata.config.StructuredPropertiesConfiguration;
import com.linkedin.metadata.dataproducts.sideeffects.DataProductUnsetSideEffect;
import com.linkedin.metadata.entity.versioning.sideeffects.LifecycleVersionSideEffect;
import com.linkedin.metadata.entity.versioning.sideeffects.VersionPropertiesSideEffect;
import com.linkedin.metadata.entity.versioning.sideeffects.VersionSetSideEffect;
import com.linkedin.metadata.entity.versioning.validation.VersionPropertiesValidator;
import com.linkedin.metadata.entity.versioning.validation.VersionSetPropertiesValidator;
import com.linkedin.metadata.forms.validation.FormPromptValidator;
import com.linkedin.metadata.ingestion.hooks.IngestionSourceRunSummaryMutator;
import com.linkedin.metadata.ingestion.validation.ExecuteIngestionAuthValidator;
import com.linkedin.metadata.ingestion.validation.IngestionSourceRunEventValidator;
import com.linkedin.metadata.ingestion.validation.ModifyIngestionSourceAuthValidator;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.schemafields.sideeffects.SchemaFieldSideEffect;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.structuredproperties.hooks.PropertyDefinitionDeleteSideEffect;
import com.linkedin.metadata.structuredproperties.hooks.StructuredPropertiesAssignmentMutator;
import com.linkedin.metadata.structuredproperties.validation.HidePropertyValidator;
import com.linkedin.metadata.structuredproperties.validation.PropertyDefinitionValidator;
import com.linkedin.metadata.structuredproperties.validation.ShowPropertyAsBadgeValidator;
import com.linkedin.metadata.structuredproperties.validation.StructuredPropertiesValidator;
import com.linkedin.metadata.structuredproperties.validation.StructuredPropertyMappingLookup;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@SpringBootTest(
    classes = {
      SpringStandardPluginConfiguration.class,
      StandardPluginConfigurationTest.PluginTestBeans.class
    })
@TestPropertySource(
    properties = {
      "metadataChangeProposal.validation.ignoreUnknown=true",
      "metadataChangeProposal.validation.extensions.enabled=false",
      "metadataChangeProposal.sideEffects.schemaField.enabled=true",
      "metadataChangeProposal.sideEffects.dataProductUnset.enabled=true",
      "metadataChangeProposal.sideEffects.aliases.enabled=true"
    })
public class StandardPluginConfigurationTest extends AbstractTestNGSpringContextTests {

  @TestConfiguration
  static class PluginTestBeans {
    @Bean(name = "entityRegistry")
    EntityRegistry entityRegistry() {
      return TestOperationContexts.constructNewEntityRegistry();
    }

    @Bean
    ConfigurationProvider configurationProvider() {
      return PluginTestConfiguration.configurationProvider();
    }
  }

  @Autowired private ApplicationContext context;

  @Autowired private ConfigurationProvider configurationProvider;

  @MockitoBean private StructuredPropertyMappingLookup structuredPropertyMappingLookup;

  @MockitoBean private MeterRegistry meterRegistry;

  @MockitoBean private ObjectMapper objectMapper;

  @BeforeClass
  private void setup() {
    Mockito.when(configurationProvider.getDatahub()).thenReturn(new DataHubConfiguration());
    Mockito.when(configurationProvider.getStructuredProperties())
        .thenReturn(
            StructuredPropertiesConfiguration.builder()
                .dropMissingPropertyValuesWithWarning(true)
                .dropOversizedKeywordValuesFromIndex(false)
                .keywordMaxLength(ESUtils.KEYWORD_MAXLENGTH)
                .build());
  }

  @Test
  public void testAspectMigrationMutatorChain_flagDisabled_isDisabled() {
    // aspectMigrationMutatorEnabled is false (RETURNS_MOCKS default) → chain receives no mutators →
    // disabled
    assertTrue(context.containsBean("aspectMigrationMutatorChain"));
    MutationHook bean = context.getBean("aspectMigrationMutatorChain", MutationHook.class);
    assertNotNull(bean);
    assertTrue(bean instanceof AspectMigrationMutatorChain);
    AspectMigrationMutatorChain chain = (AspectMigrationMutatorChain) bean;
    assertFalse(
        chain.isEnabled(), "Chain should be disabled when aspectMigrationMutatorEnabled is false");
    assertTrue(chain.getChainByAspect().isEmpty());
    assertNotNull(chain.getConfig());
    assertTrue(chain.getConfig().isEnabled());
  }

  @Test
  public void testIgnoreUnknownMutatorBeanCreation() {
    assertTrue(context.containsBean("ignoreUnknownMutator"));
    MutationHook mutator = context.getBean("ignoreUnknownMutator", MutationHook.class);
    assertNotNull(mutator);
    assertTrue(mutator instanceof IgnoreUnknownMutator);

    // Verify configuration
    assertNotNull(mutator.getConfig());
    assertTrue(mutator.getConfig().isEnabled());
    assertEquals(mutator.getConfig().getClassName(), IgnoreUnknownMutator.class.getName());
  }

  @Test
  public void testSchemaFieldSideEffectBeanCreation() {
    assertTrue(context.containsBean("schemaFieldSideEffect"));
    MCPSideEffect sideEffect = context.getBean("schemaFieldSideEffect", MCPSideEffect.class);
    assertNotNull(sideEffect);
    assertTrue(sideEffect instanceof SchemaFieldSideEffect);

    // Verify configuration
    assertNotNull(sideEffect.getConfig());
    assertTrue(sideEffect.getConfig().isEnabled());
    assertEquals(sideEffect.getConfig().getClassName(), SchemaFieldSideEffect.class.getName());
  }

  @Test
  public void testAliasesSideEffectBeanCreation() {
    assertTrue(context.containsBean("aliasesSideEffect"));
    MCPSideEffect sideEffect = context.getBean("aliasesSideEffect", MCPSideEffect.class);
    assertNotNull(sideEffect);
    assertTrue(sideEffect instanceof AliasesSideEffect);

    // Verify configuration
    assertNotNull(sideEffect.getConfig());
    assertTrue(sideEffect.getConfig().isEnabled());
    assertEquals(sideEffect.getConfig().getClassName(), AliasesSideEffect.class.getName());
  }

  @Test
  public void testDataProductUnsetSideEffectBeanCreation() {
    assertTrue(context.containsBean("dataProductUnsetSideEffect"));
    MCPSideEffect sideEffect = context.getBean("dataProductUnsetSideEffect", MCPSideEffect.class);
    assertNotNull(sideEffect);
    assertTrue(sideEffect instanceof DataProductUnsetSideEffect);

    // Verify configuration
    assertNotNull(sideEffect.getConfig());
    assertTrue(sideEffect.getConfig().isEnabled());
    assertEquals(sideEffect.getConfig().getClassName(), DataProductUnsetSideEffect.class.getName());
  }

  @Test
  public void testFieldPathValidatorBeanCreation() {
    assertTrue(context.containsBean("fieldPathValidator"));
    AspectPayloadValidator validator =
        context.getBean("fieldPathValidator", AspectPayloadValidator.class);
    assertNotNull(validator);
    assertTrue(validator instanceof FieldPathValidator);

    // Verify configuration
    assertNotNull(validator.getConfig());
    assertTrue(validator.getConfig().isEnabled());
    assertEquals(validator.getConfig().getClassName(), FieldPathValidator.class.getName());
  }

  @Test
  public void testDataHubExecutionRequestResultValidatorBeanCreation() {
    assertTrue(context.containsBean("dataHubExecutionRequestResultValidator"));
    AspectPayloadValidator validator =
        context.getBean("dataHubExecutionRequestResultValidator", AspectPayloadValidator.class);
    assertNotNull(validator);
    assertTrue(validator instanceof ExecutionRequestResultValidator);
  }

  @Test
  public void testHidePropertyValidatorBeanCreation() {
    assertTrue(context.containsBean("hidePropertyValidator"));
    AspectPayloadValidator validator =
        context.getBean("hidePropertyValidator", AspectPayloadValidator.class);
    assertNotNull(validator);
    assertTrue(validator instanceof HidePropertyValidator);
  }

  @Test
  public void testShowPropertyAsAssetBadgeValidatorBeanCreation() {
    assertTrue(context.containsBean("showPropertyAsAssetBadgeValidator"));
    AspectPayloadValidator validator =
        context.getBean("showPropertyAsAssetBadgeValidator", AspectPayloadValidator.class);
    assertNotNull(validator);
    assertTrue(validator instanceof ShowPropertyAsBadgeValidator);
  }

  @Test
  public void testFormPromptValidatorBeanCreation() {
    assertTrue(context.containsBean("formPromptValidator"));
    AspectPayloadValidator validator =
        context.getBean("formPromptValidator", AspectPayloadValidator.class);
    assertNotNull(validator);
    assertTrue(validator instanceof FormPromptValidator);
  }

  @Test
  public void testVersionPropertiesValidatorBeanCreation() {
    assertTrue(context.containsBean("versionPropertiesValidator"));
    AspectPayloadValidator validator =
        context.getBean("versionPropertiesValidator", AspectPayloadValidator.class);
    assertNotNull(validator);
    assertTrue(validator instanceof VersionPropertiesValidator);
  }

  @Test
  public void testVersionSetPropertiesValidatorBeanCreation() {
    assertTrue(context.containsBean("versionSetPropertiesValidator"));
    AspectPayloadValidator validator =
        context.getBean("versionSetPropertiesValidator", AspectPayloadValidator.class);
    assertNotNull(validator);
    assertTrue(validator instanceof VersionSetPropertiesValidator);
  }

  @Test
  public void testVersionPropertiesSideEffectBeanCreation() {
    assertTrue(context.containsBean("versionPropertiesSideEffect"));
    MCPSideEffect sideEffect = context.getBean("versionPropertiesSideEffect", MCPSideEffect.class);
    assertNotNull(sideEffect);
    assertTrue(sideEffect instanceof VersionPropertiesSideEffect);
  }

  /**
   * The version step sees status and set changes too (to decide a set once per batch and to
   * re-check a set after a rollback), the lifecycle step sees version writes (to leave a set the
   * version step decides), and both still run for snapshot writes.
   */
  @Test
  public void testVersioningSideEffectsSubscribeToTheAspectsTheyDecideOn() throws Exception {
    MCPSideEffect versionProperties =
        context.getBean("versionPropertiesSideEffect", MCPSideEffect.class);
    MCPSideEffect lifecycle = context.getBean("lifecycleVersionSideEffect", MCPSideEffect.class);
    assertTrue(lifecycle instanceof LifecycleVersionSideEffect);

    assertEquals(
        aspectNames(versionProperties),
        java.util.Set.of("versionProperties", "status", "versionSetProperties"));
    assertEquals(aspectNames(lifecycle), java.util.Set.of("status", "versionProperties"));

    java.lang.reflect.Method appliesToSnapshots =
        MCPSideEffect.class.getDeclaredMethod("appliesToVersionSnapshots");
    appliesToSnapshots.setAccessible(true);
    assertEquals(appliesToSnapshots.invoke(versionProperties), Boolean.TRUE);
    assertEquals(appliesToSnapshots.invoke(lifecycle), Boolean.TRUE);
  }

  /**
   * Deletes reach the versioning side effects after commit (the repair of a set's latest after a
   * hard delete or a status delete); the set step, which runs on the repair's write, does not need
   * them.
   */
  @Test
  public void testVersioningSideEffectsSeeDeletesAfterCommit() {
    MCPSideEffect versionProperties =
        context.getBean("versionPropertiesSideEffect", MCPSideEffect.class);
    MCPSideEffect lifecycle = context.getBean("lifecycleVersionSideEffect", MCPSideEffect.class);
    assertTrue(versionProperties.getConfig().getSupportedOperations().contains("DELETE"));
    assertTrue(lifecycle.getConfig().getSupportedOperations().contains("DELETE"));
  }

  private static java.util.Set<String> aspectNames(MCPSideEffect sideEffect) {
    return sideEffect.getConfig().getSupportedEntityAspectNames().stream()
        .map(
            com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig.EntityAspectName
                ::getAspectName)
        .collect(java.util.stream.Collectors.toSet());
  }

  @Test
  public void testVersionSetSideEffectBeanCreation() {
    assertTrue(context.containsBean("versionSetSideEffect"));
    MCPSideEffect sideEffect = context.getBean("versionSetSideEffect", MCPSideEffect.class);
    assertNotNull(sideEffect);
    assertTrue(sideEffect instanceof VersionSetSideEffect);
  }

  @Test
  public void testUrnAnnotationValidatorBeanCreation() {
    assertTrue(context.containsBean("urnAnnotationValidator"));
    AspectPayloadValidator validator =
        context.getBean("urnAnnotationValidator", AspectPayloadValidator.class);
    assertNotNull(validator);
    assertTrue(validator instanceof UrnAnnotationValidator);
  }

  @Test
  public void testUserDeleteValidatorBeanCreation() {
    assertTrue(context.containsBean("UserDeleteValidator"));
    AspectPayloadValidator validator =
        context.getBean("UserDeleteValidator", AspectPayloadValidator.class);
    assertNotNull(validator);
    assertTrue(validator instanceof UserDeleteValidator);
  }

  @Test
  public void testCorpUserPrivilegedFlagsValidatorBeanCreation() {
    assertTrue(context.containsBean("corpUserPrivilegedFlagsValidator"));
    AspectPayloadValidator validator =
        context.getBean("corpUserPrivilegedFlagsValidator", AspectPayloadValidator.class);
    assertNotNull(validator);
    assertTrue(validator instanceof CorpUserPrivilegedFlagsValidator);
  }

  @Test
  public void testModifyIngestionSourceAuthValidatorBeanCreation() {
    assertTrue(context.containsBean("ModifyIngestionSourceAuthValidator"));
    AspectPayloadValidator validator =
        context.getBean("ModifyIngestionSourceAuthValidator", AspectPayloadValidator.class);
    assertNotNull(validator);
    assertTrue(validator instanceof ModifyIngestionSourceAuthValidator);
  }

  @Test
  public void testExecuteIngestionAuthValidatorBeanCreation() {
    assertTrue(context.containsBean("ExecuteIngestionAuthValidator"));
    AspectPayloadValidator validator =
        context.getBean("ExecuteIngestionAuthValidator", AspectPayloadValidator.class);
    assertNotNull(validator);
    assertTrue(validator instanceof ExecuteIngestionAuthValidator);
  }

  @Test
  public void testIngestionSourceRunEventValidatorBeanCreation() {
    AspectPayloadValidator validator =
        context.getBean("ingestionSourceRunEventValidator", AspectPayloadValidator.class);
    assertTrue(validator instanceof IngestionSourceRunEventValidator);
    assertEquals(
        validator.getConfig().getSupportedEntityAspectNames().stream()
            .map(name -> name.getEntityName() + "/" + name.getAspectName())
            .toList(),
        List.of(
            "dataHubIngestionSource/dataHubIngestionSourceRunEvent",
            "dataHubIngestionSource/dataHubIngestionSourceRunSummary"));
    assertEquals(
        validator.getConfig().getSupportedOperations(),
        IngestionSourceRunSummaryMutator.pluginConfig().getSupportedOperations());
  }

  @Test
  public void testIngestionSourceRunSummaryMutatorBeanCreation() {
    MutationHook mutator = context.getBean("ingestionSourceRunSummaryMutator", MutationHook.class);
    assertTrue(mutator instanceof IngestionSourceRunSummaryMutator);
    assertEquals(
        mutator.getConfig().getSupportedEntityAspectNames().stream()
            .map(name -> name.getEntityName() + "/" + name.getAspectName())
            .toList(),
        List.of("dataHubIngestionSource/dataHubIngestionSourceRunSummary"));
  }

  @Test
  public void testCreateIfNotExistsValidatorBeanCreation() {
    assertTrue(context.containsBean("createIfNotExistsValidator"));
    AspectPayloadValidator validator =
        context.getBean("createIfNotExistsValidator", AspectPayloadValidator.class);
    assertNotNull(validator);
    assertTrue(validator instanceof CreateIfNotExistsValidator);

    // Verify configuration
    assertNotNull(validator.getConfig());
    assertTrue(validator.getConfig().isEnabled());
    assertEquals(validator.getConfig().getClassName(), CreateIfNotExistsValidator.class.getName());
    assertEquals(
        validator.getConfig().getSupportedOperations(), List.of("CREATE", "CREATE_ENTITY"));
  }

  @Test
  public void testConditionalWriteValidatorBeanCreation() {
    assertTrue(context.containsBean("conditionalWriteValidator"));
    AspectPayloadValidator validator =
        context.getBean("conditionalWriteValidator", AspectPayloadValidator.class);
    assertNotNull(validator);
    assertTrue(validator instanceof ConditionalWriteValidator);

    // Verify configuration
    assertNotNull(validator.getConfig());
    assertTrue(validator.getConfig().isEnabled());
    assertEquals(validator.getConfig().getClassName(), ConditionalWriteValidator.class.getName());
    assertEquals(
        validator.getConfig().getSupportedOperations(),
        List.of("CREATE", "CREATE_ENTITY", "DELETE", "UPSERT", "UPDATE", "PATCH"));
  }

  @Test
  public void testFieldPathMutatorBeanCreation() {
    assertTrue(context.containsBean("fieldPathMutator"));
    MutationHook mutator = context.getBean("fieldPathMutator", MutationHook.class);
    assertNotNull(mutator);
    assertTrue(mutator instanceof FieldPathMutator);

    // Verify configuration
    assertNotNull(mutator.getConfig());
    assertTrue(mutator.getConfig().isEnabled());
    assertEquals(mutator.getConfig().getClassName(), FieldPathMutator.class.getName());
    assertEquals(
        mutator.getConfig().getSupportedOperations(),
        List.of("CREATE", "UPSERT", "UPDATE", "RESTATE", "PATCH"));
  }

  @Test
  public void testOwnershipOwnerTypesBeanCreation() {
    assertTrue(context.containsBean("ownershipOwnerTypes"));
    MutationHook mutator = context.getBean("ownershipOwnerTypes", MutationHook.class);
    assertNotNull(mutator);
    assertTrue(mutator instanceof OwnershipOwnerTypes);

    // Verify configuration
    assertNotNull(mutator.getConfig());
    assertTrue(mutator.getConfig().isEnabled());
    assertEquals(mutator.getConfig().getClassName(), OwnershipOwnerTypes.class.getName());
    assertEquals(
        mutator.getConfig().getSupportedOperations(),
        List.of("CREATE", "CREATE_ENTITY", "UPSERT", "UPDATE", "RESTATE", "PATCH"));
  }

  @Test
  public void testStructuredPropertiesAssignmentMutatorBeanCreation() {
    assertTrue(context.containsBean("structuredPropertiesAssignmentMutator"));
    MutationHook mutator =
        context.getBean("structuredPropertiesAssignmentMutator", MutationHook.class);
    assertNotNull(mutator);
    assertTrue(mutator instanceof StructuredPropertiesAssignmentMutator);

    // Verify configuration
    assertNotNull(mutator.getConfig());
    assertTrue(mutator.getConfig().isEnabled());
    assertEquals(
        mutator.getConfig().getClassName(), StructuredPropertiesAssignmentMutator.class.getName());
    assertEquals(
        mutator.getConfig().getSupportedOperations(),
        List.of("CREATE", "CREATE_ENTITY", "UPSERT", "UPDATE", "PATCH"));
  }

  @Test
  public void testPropertyDefinitionValidatorBeanCreation() {
    assertTrue(context.containsBean("propertyDefinitionValidator"));
    AspectPayloadValidator validator =
        context.getBean("propertyDefinitionValidator", AspectPayloadValidator.class);
    assertNotNull(validator);
    assertTrue(validator instanceof PropertyDefinitionValidator);

    // Verify configuration
    assertNotNull(validator.getConfig());
    assertTrue(validator.getConfig().isEnabled());
    assertEquals(validator.getConfig().getClassName(), PropertyDefinitionValidator.class.getName());
    assertEquals(
        validator.getConfig().getSupportedOperations(),
        List.of("CREATE", "CREATE_ENTITY", "UPSERT"));
  }

  @Test
  public void testStructuredPropertiesValidatorBeanCreation() {
    assertTrue(context.containsBean("structuredPropertiesValidator"));
    AspectPayloadValidator validator =
        context.getBean("structuredPropertiesValidator", AspectPayloadValidator.class);
    assertNotNull(validator);
    assertTrue(validator instanceof StructuredPropertiesValidator);

    // Verify configuration
    assertNotNull(validator.getConfig());
    assertTrue(validator.getConfig().isEnabled());
    assertEquals(
        validator.getConfig().getClassName(), StructuredPropertiesValidator.class.getName());
    assertEquals(
        validator.getConfig().getSupportedOperations(),
        List.of("CREATE", "CREATE_ENTITY", "UPSERT", "UPDATE", "PATCH", "DELETE"));
  }

  @Test
  public void testPropertyDefinitionDeleteSideEffectBeanCreation() {
    assertTrue(context.containsBean("propertyDefinitionDeleteSideEffect"));
    MCPSideEffect sideEffect =
        context.getBean("propertyDefinitionDeleteSideEffect", MCPSideEffect.class);
    assertNotNull(sideEffect);
    assertTrue(sideEffect instanceof PropertyDefinitionDeleteSideEffect);

    // Verify configuration
    assertNotNull(sideEffect.getConfig());
    assertTrue(sideEffect.getConfig().isEnabled());
    assertEquals(
        sideEffect.getConfig().getClassName(), PropertyDefinitionDeleteSideEffect.class.getName());
    assertEquals(sideEffect.getConfig().getSupportedOperations(), List.of("DELETE"));
  }

  @Test
  public void testDataPlatformInstanceWriteAuthorizationValidatorRegisteredByDefault() {
    AspectPayloadValidator validator =
        context.getBean(
            "dataPlatformInstanceWriteAuthorizationValidator", AspectPayloadValidator.class);
    assertTrue(validator instanceof DataPlatformInstanceWriteAuthorizationValidator);
    assertTrue(validator.getConfig().isEnabled());
    assertEquals(
        validator.getConfig().getSupportedOperations(),
        List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY", "RESTATE", "PATCH"));
  }

  @Test
  public void testDataPlatformInstanceWriteAuthorizationValidatorToggleOff() {
    new ApplicationContextRunner()
        .withUserConfiguration(SpringStandardPluginConfiguration.class, PluginTestBeans.class)
        .withBean(StructuredPropertyMappingLookup.class, () -> structuredPropertyMappingLookup)
        .withBean(MeterRegistry.class, () -> meterRegistry)
        .withBean(ObjectMapper.class, () -> objectMapper)
        .withPropertyValues(
            "metadataChangeProposal.validation.ignoreUnknown=true",
            "metadataChangeProposal.validation.extensions.enabled=false",
            "metadataChangeProposal.validation.aspectAuthorization.dataPlatformInstance.enabled=false")
        .run(
            ctx ->
                assertFalse(ctx.containsBean("dataPlatformInstanceWriteAuthorizationValidator")));
  }
}
