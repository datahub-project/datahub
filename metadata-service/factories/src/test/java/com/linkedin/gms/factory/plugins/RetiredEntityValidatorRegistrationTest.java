package com.linkedin.gms.factory.plugins;

import static com.linkedin.events.metadata.ChangeType.CREATE;
import static com.linkedin.events.metadata.ChangeType.CREATE_ENTITY;
import static com.linkedin.events.metadata.ChangeType.DELETE;
import static com.linkedin.events.metadata.ChangeType.PATCH;
import static com.linkedin.events.metadata.ChangeType.RESTATE;
import static com.linkedin.events.metadata.ChangeType.UPDATE;
import static com.linkedin.events.metadata.ChangeType.UPSERT;
import static com.linkedin.metadata.Constants.DATAHUB_POLICY_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.Constants.POLICY_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_ENTITY_NAME;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import java.util.List;
import org.testng.annotations.Test;

/**
 * Pins which writes reach the validators that stop writes adding references to retired entity
 * types. A write left out is a path that can add one.
 */
public class RetiredEntityValidatorRegistrationTest {

  private static final List<ChangeType> WRITES =
      List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, PATCH);

  private final SpringStandardPluginConfiguration configuration =
      new SpringStandardPluginConfiguration();

  @Test
  public void testEveryWriteOfEveryAspectReachesTheReferenceValidator() {
    final AspectPayloadValidator validator = configuration.retiredEntityReferenceValidator();
    for (final ChangeType write : WRITES) {
      assertTrue(
          validator.shouldApply(write, DATASET_ENTITY_NAME, OWNERSHIP_ASPECT_NAME), write.name());
      assertTrue(validator.shouldApply(write, "futureEntity", "futureAspect"), write.name());
    }
    // Deletes add nothing, and RESTATE re-emits stored aspects.
    assertFalse(validator.shouldApply(DELETE, DATASET_ENTITY_NAME, OWNERSHIP_ASPECT_NAME));
    assertFalse(validator.shouldApply(RESTATE, DATASET_ENTITY_NAME, OWNERSHIP_ASPECT_NAME));
  }

  /** The reference catalog's type-name fields are in many aspects, so every aspect is checked. */
  @Test
  public void testEveryWriteOfEveryAspectReachesTheTypeNameValidator() {
    final AspectPayloadValidator validator = configuration.retiredEntityTypeNameValidator();
    for (final ChangeType write : WRITES) {
      assertTrue(
          validator.shouldApply(write, POLICY_ENTITY_NAME, DATAHUB_POLICY_INFO_ASPECT_NAME),
          write.name());
      assertTrue(
          validator.shouldApply(
              write, STRUCTURED_PROPERTY_ENTITY_NAME, STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME),
          write.name());
      assertTrue(validator.shouldApply(write, "dataHubView", "dataHubViewInfo"), write.name());
      assertTrue(validator.shouldApply(write, "futureEntity", "futureAspect"), write.name());
    }
    assertFalse(validator.shouldApply(DELETE, POLICY_ENTITY_NAME, DATAHUB_POLICY_INFO_ASPECT_NAME));
    assertFalse(
        validator.shouldApply(RESTATE, POLICY_ENTITY_NAME, DATAHUB_POLICY_INFO_ASPECT_NAME));
  }
}
