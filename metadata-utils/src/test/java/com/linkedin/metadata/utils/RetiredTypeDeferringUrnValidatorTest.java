package com.linkedin.metadata.utils;

import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_URN;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.key.CorpUserKey;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import java.util.List;
import org.testng.annotations.Test;

/**
 * The urn validation of a write leaves urns of retired entity types to the pre-commit validators
 * and validates every other urn as {@link EntityRegistryUrnValidator} does.
 */
public class RetiredTypeDeferringUrnValidatorTest {

  private static final String USER = "urn:li:corpuser:datahub";

  @Test
  public void testUrnOfRetiredTypeIsLeftToThePreCommitValidators() {
    assertTrue(isValid(RetiredNamesForTests.TOMBSTONE, RETIRED_ENTITY_URN));
  }

  @Test
  public void testUrnOfRetiredTypeIsRejectedWhenNothingIsRetired() {
    assertFalse(isValid(RetiredNames.EMPTY, RETIRED_ENTITY_URN));
  }

  @Test
  public void testOtherUrnsValidatedAsBefore() {
    assertFalse(isValid(RetiredNamesForTests.TOMBSTONE, "urn:li:neverRegistered:x"));
    assertTrue(isValid(RetiredNamesForTests.TOMBSTONE, USER));
    assertTrue(isValid(RetiredNames.EMPTY, USER));
  }

  private static boolean isValid(RetiredNames retiredNames, String owner) {
    RetiredTypeDeferringUrnValidator validator =
        new RetiredTypeDeferringUrnValidator(registry(retiredNames));
    validator.setCurrentEntitySpec(mock(EntitySpec.class));
    boolean[] valid = {true};
    RecordTemplateValidator.validate(
        new Ownership()
            .setOwners(
                new OwnerArray(
                    List.of(
                        new Owner()
                            .setOwner(UrnUtils.getUrn(owner))
                            .setType(OwnershipType.DATAOWNER)))),
        result -> valid[0] = false,
        validator);
    return valid[0];
  }

  private static EntityRegistry registry(RetiredNames retiredNames) {
    AspectSpec keySpec = mock(AspectSpec.class);
    when(keySpec.getPegasusSchema()).thenReturn(new CorpUserKey().schema());
    doReturn(CorpUserKey.class).when(keySpec).getDataTemplateClass();
    EntitySpec corpUser = mock(EntitySpec.class);
    when(corpUser.getKeyAspectSpec()).thenReturn(keySpec);
    EntityRegistry registry = mock(EntityRegistry.class);
    when(registry.getRetiredNames()).thenReturn(retiredNames);
    when(registry.getEntitySpec("corpuser")).thenReturn(corpUser);
    return registry;
  }
}
