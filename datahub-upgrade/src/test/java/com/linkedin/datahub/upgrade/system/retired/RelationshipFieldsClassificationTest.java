package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.system.retired.RelationshipFields.Field;
import com.linkedin.datahub.upgrade.system.retired.RelationshipFields.Shape;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.retired.ReferenceCatalog;
import com.linkedin.metadata.utils.retired.ReferenceRule;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.testng.annotations.Test;

/**
 * Makes the cleanup read the same rule as the catalog for every {@code @Relationship} field it
 * could edit. The cleanup leaves a retired urn in a list or optional field only when the field's
 * catalog row says so, so a field the catalog does not find under the path the cleanup uses would
 * fall back to a default instead of its reviewed rule.
 */
public class RelationshipFieldsClassificationTest {

  private static final EntityRegistry REGISTRY =
      GraphEdgeReferenceLookupTest.OP_CONTEXT.getEntityRegistry();

  @Test
  public void testEveryEditableRelationshipFieldHasACatalogRule() {
    final ReferenceCatalog catalog = ReferenceCatalog.load(REGISTRY);
    final RelationshipFields fields =
        new RelationshipFields(REGISTRY, RelationshipFields.leavesByCatalog(catalog));
    final Set<String> missing = new TreeSet<>();
    for (EntitySpec entity : REGISTRY.getEntitySpecs().values()) {
      for (AspectSpec aspect : entity.getAspectSpecs()) {
        for (Field field : fields.fieldsOfAspect(entity.getName(), aspect.getName())) {
          if ((field.shape() == Shape.LIST || field.shape() == Shape.OPTIONAL)
              && catalog.rule(field.aspectName(), field.path()) == ReferenceRule.UNCLASSIFIED) {
            missing.add(field.aspectName() + "\t" + field.path());
          }
        }
      }
    }
    assertTrue(
        missing.isEmpty(),
        "@Relationship fields with no rule in "
            + ReferenceCatalog.RULES_RESOURCE
            + ":\n"
            + missing.stream().map(name -> "  " + name).collect(Collectors.joining("\n")));
  }

  /** Fields where an empty value means "all" keep the urn, so the cleanup never widens them. */
  @Test
  public void testFieldsWhereEmptyMeansAllAreLeftInPlace() {
    final RelationshipFields fields =
        new RelationshipFields(
            REGISTRY, RelationshipFields.leavesByCatalog(ReferenceCatalog.load(REGISTRY)));
    final Set<String> leaves =
        REGISTRY.getEntitySpecs().values().stream()
            .flatMap(
                entity ->
                    entity.getAspectSpecs().stream()
                        .flatMap(
                            aspect ->
                                fields.fieldsOfAspect(entity.getName(), aspect.getName()).stream()))
            .filter(Field::widens)
            .map(Field::name)
            .collect(Collectors.toSet());
    assertTrue(leaves.contains("dataHubPolicyInfo.actors.roles"), leaves.toString());
    assertTrue(leaves.contains("formInfo.actors.ownershipTypes"), leaves.toString());
  }
}
