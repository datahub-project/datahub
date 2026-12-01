package com.linkedin.metadata.aspect.consistency.check.assertion;

import com.linkedin.assertion.AssertionInfo;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RequiredFieldNotPresentException;
import com.linkedin.entity.EntityResponse;
import com.linkedin.metadata.aspect.consistency.ConsistencyIssue;
import com.linkedin.metadata.aspect.consistency.check.CheckContext;
import com.linkedin.metadata.aspect.consistency.fix.ConsistencyFixType;
import com.linkedin.metadata.aspect.consistency.fix.HardDeleteEntityFix;
import com.linkedin.metadata.aspect.utils.AssertionUtils;
import com.linkedin.metadata.models.registry.EntityRegistry;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.springframework.stereotype.Component;

/**
 * Check that the entity referenced by an assertion exists.
 *
 * <p>If the referenced entity has been hard-deleted, the assertion is orphaned and should also be
 * hard-deleted to maintain referential integrity.
 */
@Component("consistencyAssertionEntityNotFoundCheck")
public class AssertionEntityNotFoundCheck extends AbstractAssertionCheck {

  public AssertionEntityNotFoundCheck(@Nonnull EntityRegistry entityRegistry) {
    super(entityRegistry);
  }

  @Override
  @Nonnull
  public String getName() {
    return "Assertion Entity Not Found";
  }

  @Override
  @Nonnull
  public String getDescription() {
    return "Checks that the entity referenced by an assertion exists (not hard-deleted)";
  }

  @Override
  @Nonnull
  protected List<ConsistencyIssue> checkAssertion(
      @Nonnull CheckContext ctx,
      @Nonnull Urn assertionUrn,
      @Nonnull EntityResponse response,
      @Nonnull AssertionInfo assertionInfo) {

    final Urn entityUrn = target(assertionInfo);
    if (entityUrn == null) {
      return Collections.emptyList();
    }

    // Skip a target type an assertion cannot have as its primary entity (for example a schemaField)
    if (!isValidAssertionEntityType(entityUrn.getEntityType())) {
      return Collections.emptyList();
    }

    // Check if entity exists (including soft-deleted)
    if (!referencedEntityExists(ctx, entityUrn)) {
      return List.of(
          createIssueBuilder(assertionUrn, ConsistencyFixType.HARD_DELETE)
              .description(String.format("Assertion references non-existent entity: %s", entityUrn))
              .relatedUrns(List.of(entityUrn))
              .hardDeleteUrns(List.of(assertionUrn))
              // The target may be re-created before the fix runs; the fix then keeps the assertion.
              .metadata(Map.of(HardDeleteEntityFix.REQUIRE_ABSENT_URN, entityUrn.toString()))
              .build());
    }

    return Collections.emptyList();
  }

  /**
   * The entityUrn, else the entity named in the type's sub-property, which an assertion written
   * without entityUrn still carries; null when neither names one.
   */
  @Nullable
  private static Urn target(@Nonnull AssertionInfo assertionInfo) {
    if (assertionInfo.hasEntityUrn() && assertionInfo.getEntityUrn() != null) {
      return assertionInfo.getEntityUrn();
    }
    try {
      return AssertionUtils.getEntityFromAssertionInfo(assertionInfo);
    } catch (RequiredFieldNotPresentException e) {
      // A sub-property without its entity names no target.
      return null;
    }
  }
}
